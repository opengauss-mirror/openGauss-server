/* -------------------------------------------------------------------------
 *
 * regproc.c
 *	  Functions for the built-in types regproc, regclass, regtype, etc.
 *
 * These types are all binary-compatible with type Oid, and rely on Oid
 * for comparison and so forth.  Their only interesting behavior is in
 * special I/O conversion routines.
 *
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 *
 * IDENTIFICATION
 *	  src/backend/utils/adt/regproc.c
 *
 * -------------------------------------------------------------------------
 */
#include "postgres.h"
#include "knl/knl_variable.h"

#include <ctype.h>

#include "access/genam.h"
#include "access/heapam.h"
#include "catalog/gs_package.h"
#include "catalog/indexing.h"
#include "catalog/namespace.h"
#include "catalog/objectaddress.h"
#include "catalog/pg_class.h"
#include "catalog/pg_collation.h"
#include "catalog/pg_operator.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_ts_config.h"
#include "catalog/pg_ts_dict.h"
#include "catalog/pg_type.h"
#include "commands/dbcommands.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "executor/spi.h"
#include "parser/parse_type.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/fmgrtab.h"
#include "utils/lsyscache.h"
#include "utils/syscache.h"
#include "utils/snapmgr.h"
#include "catalog/pg_proc_fn.h"
#include "catalog/pg_type_fn.h"

static void parseNameAndArgTypes(const char* string, bool allowNone, List** names, int* nargs, Oid* argtypes);

static char *format_operator_internal(Oid operator_oid, bool force_qualify);
static char *format_procedure_internal(Oid procedure_oid, bool force_qualify);

static Datum regprocin_booststrap(char* procname)
{
    RegProcedure result = InvalidOid;
    int matches = 0;
    Relation hdesc;
    ScanKeyData skey[1];
    SysScanDesc sysscan;
    HeapTuple tuple;
    const FuncGroup* gfuncs = NULL;

    ScanKeyInit(&skey[0], Anum_pg_proc_proname, BTEqualStrategyNumber, F_NAMEEQ, CStringGetDatum(procname));

    hdesc = heap_open(ProcedureRelationId, AccessShareLock);
#ifndef ENABLE_MULTIPLE_NODES
    sysscan = systable_beginscan(hdesc, ProcedureNameArgsNspNewIndexId, true, NULL, 1, skey);
#else
    sysscan = systable_beginscan(hdesc, ProcedureNameArgsNspIndexId, true, NULL, 1, skey);
#endif
    while (HeapTupleIsValid(tuple = systable_getnext(sysscan))) {
        result = (RegProcedure)HeapTupleGetOid(tuple);
        if (++matches > 1)
            break;
    }

    systable_endscan(sysscan);
    heap_close(hdesc, AccessShareLock);

    // we also search the built-in functions
    if (BootUsingBuiltinFunc && matches < 1) {
        gfuncs = SearchBuiltinFuncByName(procname);
        if (gfuncs != NULL) {
            matches += gfuncs->fnums;
            result = gfuncs->funcs[0].foid;
        }
    }

    if (matches == 0) {
        ereport(ERROR, (errcode(ERRCODE_UNDEFINED_FUNCTION), errmsg("function \"%s\" does not exist", procname)));
    } else if (matches > 1) {
        ereport(ERROR,
            (errcode(ERRCODE_AMBIGUOUS_FUNCTION),
                errmsg("more than one function named \"%s\", %d functions are found", procname, matches)));
    }

    PG_RETURN_OID(result);
}

/*****************************************************************************
 *	 USER I/O ROUTINES														 *
 *****************************************************************************/

/*
 * regprocin		- converts "proname" to proc OID
 *
 * We also accept a numeric OID, for symmetry with the output routine.
 *
 * '-' signifies unknown (OID 0).  In all other cases, the input must
 * match an existing pg_proc entry.
 */
Datum regprocin(PG_FUNCTION_ARGS)
{
    char* pro_name_or_oid = PG_GETARG_CSTRING(0);
    RegProcedure result = InvalidOid;
    List* names = NIL;
    FuncCandidateList clist;

    /* '-' ? */
    if (strcmp(pro_name_or_oid, "-") == 0)
        PG_RETURN_OID(InvalidOid);

    /* Numeric OID? */
    if (pro_name_or_oid[0] >= '0' && pro_name_or_oid[0] <= '9' &&
        strspn(pro_name_or_oid, "0123456789") == strlen(pro_name_or_oid)) {
        result = DatumGetObjectId(DirectFunctionCall1(oidin, CStringGetDatum(pro_name_or_oid)));
        PG_RETURN_OID(result);
    }

    /* Else it's a name, possibly schema-qualified */

    /*
     * In bootstrap mode we assume the given name is not schema-qualified, and
     * just search pg_proc for a unique match.	This is needed for
     * initializing other system catalogs (pg_namespace may not exist yet, and
     * certainly there are no schemas other than pg_catalog).
     */
    if (IsBootstrapProcessingMode()) {
        return regprocin_booststrap(pro_name_or_oid);
    }

    if (u_sess->attr.attr_sql.enable_ignore_case_in_dquotes) {
        int length = strlen(pro_name_or_oid);
        if(length > 0 && pro_name_or_oid[0] == '\"' && pro_name_or_oid[length-1] == '\"')
            pro_name_or_oid = pg_strtolower(pro_name_or_oid);
    }

    /*
     * Normal case: parse the name into components and see if it matches any
     * pg_proc entries in the current search path.
     */
    names = stringToQualifiedNameList(pro_name_or_oid);
    clist = FuncnameGetCandidates(names, -1, NIL, false, false, false);

    if (clist == NULL) {
        ereport(
            ERROR, (errcode(ERRCODE_UNDEFINED_FUNCTION), errmsg("function \"%s\" does not exist", pro_name_or_oid)));
    } else if (clist->next != NULL) {
        ereport(ERROR,
            (errcode(ERRCODE_AMBIGUOUS_FUNCTION), errmsg("more than one function named \"%s\"", pro_name_or_oid)));
    }

    result = clist->oid;
    list_free_ext(names);

    PG_RETURN_OID(result);
}

/*
 * regprocout		- converts proc OID to "pro_name"
 */
Datum regprocout(PG_FUNCTION_ARGS)
{
    RegProcedure proid = PG_GETARG_OID(0);
    char* result = NULL;
    HeapTuple proctup;

    if (proid == InvalidOid) {
        result = pstrdup("-");
        PG_RETURN_CSTRING(result);
    }

    proctup = SearchSysCache1(PROCOID, ObjectIdGetDatum(proid));

    if (HeapTupleIsValid(proctup)) {
        Form_pg_proc procform = (Form_pg_proc)GETSTRUCT(proctup);
        char* proname = NameStr(procform->proname);

        /*
         * In bootstrap mode, skip the fancy namespace stuff and just return
         * the proc name.  (This path is only needed for debugging output
         * anyway.)
         */
        if (IsBootstrapProcessingMode())
            result = pstrdup(proname);
        else {
            char* nspname = NULL;
            FuncCandidateList clist;

            /*
             * Would this proc be found (uniquely!) by regprocin? If not,
             * qualify it.
             */
            clist = FuncnameGetCandidates(list_make1(makeString(proname)), -1, NIL, false, false, false);
            if (clist != NULL && clist->next == NULL && clist->oid == proid)
                nspname = NULL;
            else
                nspname = get_namespace_name(procform->pronamespace);

            result = quote_qualified_identifier(nspname, proname);
        }

        ReleaseSysCache(proctup);
    } else {
        /* If OID doesn't match any pg_proc entry, return it numerically */
        result = (char*)palloc(NAMEDATALEN);
        errno_t rc = snprintf_s(result, NAMEDATALEN, NAMEDATALEN - 1, "%u", proid);
        securec_check_ss(rc, "\0", "\0");
    }

    PG_RETURN_CSTRING(result);
}

/*
 *		regprocrecv			- converts external binary format to regproc
 */
Datum regprocrecv(PG_FUNCTION_ARGS)
{
    /* Exactly the same as oidrecv, so share code */
    return oidrecv(fcinfo);
}

/*
 *		regprocsend			- converts regproc to binary format
 */
Datum regprocsend(PG_FUNCTION_ARGS)
{
    /* Exactly the same as oidsend, so share code */
    return oidsend(fcinfo);
}

/*
 * regprocedurein		- converts "proname(args)" to proc OID
 *
 * We also accept a numeric OID, for symmetry with the output routine.
 *
 * '-' signifies unknown (OID 0).  In all other cases, the input must
 * match an existing pg_proc entry.
 */
Datum regprocedurein(PG_FUNCTION_ARGS)
{
    char* pro_name_or_oid = PG_GETARG_CSTRING(0);
    RegProcedure result = InvalidOid;
    List* names = NIL;
    int nargs;
    Oid argtypes[FUNC_MAX_ARGS];
    FuncCandidateList clist;

    /* '-' ? */
    if (strcmp(pro_name_or_oid, "-") == 0)
        PG_RETURN_OID(InvalidOid);

    /* Numeric OID? */
    if (pro_name_or_oid[0] >= '0' && pro_name_or_oid[0] <= '9' &&
        strspn(pro_name_or_oid, "0123456789") == strlen(pro_name_or_oid)) {
        result = DatumGetObjectId(DirectFunctionCall1(oidin, CStringGetDatum(pro_name_or_oid)));
        PG_RETURN_OID(result);
    }

    if (u_sess->attr.attr_sql.enable_ignore_case_in_dquotes) {
        int length = strlen(pro_name_or_oid);
        int count = 0;
        if (length > 0) {
            for(int i = 0; i< length; i++) {
                if(pro_name_or_oid[i] == '\"')
                    count++;
            }
            if(count % 2 == 0)
                pro_name_or_oid = pg_strtolower(pro_name_or_oid);
        }
    }

    /*
     * Else it's a name and arguments.  Parse the name and arguments, look up
     * potential matches in the current namespace search list, and scan to see
     * which one exactly matches the given argument types.	(There will not be
     * more than one match.)
     *
     * XXX at present, this code will not work in bootstrap mode, hence this
     * datatype cannot be used for any system column that needs to receive
     * data during bootstrap.
     */
    parseNameAndArgTypes(pro_name_or_oid, false, &names, &nargs, argtypes);

    clist = FuncnameGetCandidates(names, nargs, NIL, false, false, false);

    for (; clist; clist = clist->next) {
        if (memcmp(clist->args, argtypes, nargs * sizeof(Oid)) == 0)
            break;
    }

    if (clist == NULL)
        ereport(
            ERROR, (errcode(ERRCODE_UNDEFINED_FUNCTION), errmsg("function \"%s\" does not exist", pro_name_or_oid)));

    result = clist->oid;
    list_free_ext(names);

    PG_RETURN_OID(result);
}

/*
 * format_procedure		- converts proc OID to "pro_name(args)"
 *
 * This exports the useful functionality of regprocedureout for use
 * in other backend modules.  The result is a palloc'd string.
 */
char* format_procedure(Oid procedure_oid)
{
    return format_procedure_internal(procedure_oid, false);
}

char *
format_procedure_qualified(Oid procedure_oid)
{
    return format_procedure_internal(procedure_oid, true);
}

/*
 * Output an objname/objargs representation for the procedure with the
 * given OID.  If it doesn't exist, an error is thrown.
 *
 * This can be used to feed get_object_address.
 */
void
format_procedure_parts(Oid procedure_oid, List **objnames, List **objargs)
{
    HeapTuple   proctup;
    Form_pg_proc procform;
    int         nargs;
    int         i;

    proctup = SearchSysCache1(PROCOID, ObjectIdGetDatum(procedure_oid));

    if (!HeapTupleIsValid(proctup))
        elog(ERROR, "cache lookup failed for procedure with OID %u", procedure_oid);

    procform = (Form_pg_proc) GETSTRUCT(proctup);
    nargs = procform->pronargs;

    *objnames = list_make2(get_namespace_name_or_temp(procform->pronamespace),
                          pstrdup(NameStr(procform->proname)));
    *objargs = NIL;
    for (i = 0; i < nargs; i++)
    {
        Oid         thisargtype = procform->proargtypes.values[i];

        *objargs = lappend(*objargs, format_type_be_qualified(thisargtype));
    }

    ReleaseSysCache(proctup);
}


char * format_procedure_no_visible(Oid procedure_oid)
{
    char* result = NULL;
    HeapTuple proctup;
    proctup = SearchSysCacheCopy1(PROCOID, ObjectIdGetDatum(procedure_oid));
    if (HeapTupleIsValid(proctup)) {
        Form_pg_proc procform = (Form_pg_proc)GETSTRUCT(proctup);
        char* proname = NameStr(procform->proname);
        StringInfoData buf;
        initStringInfo(&buf);
        appendStringInfo(&buf, "%s(", proname);
        bool isNull = false;
        Datum argTypeDtum = ProcedureGetAllArgTypes(proctup, &isNull);
        oidvector* proargs = (oidvector*)PG_DETOAST_DATUM(argTypeDtum);
        int nargs = proargs->dim1;
        int i;
        for (i = 0; i < nargs; i++) {
            if (i > 0)
                appendStringInfoChar(&buf, ',');
            MakeTypeNamesStrForTypeOid(&buf, proargs->values[i]);
        }
        appendStringInfoChar(&buf, ')');
        result = buf.data;
        heap_freetuple(proctup);
    } else {
        /* If OID doesn't match any pg_proc entry, return it numerically */
        result = (char*)palloc(NAMEDATALEN);
        errno_t rc = snprintf_s(result, NAMEDATALEN, NAMEDATALEN - 1, "%u", procedure_oid);
        securec_check_ss(rc, "\0", "\0");
    }
    return result;
}

 /*
  * Routine to produce regprocedure names; see format_procedure above.
  *
  * force_qualify says whether to schema-qualify; if true, the name is always
  * qualified regardless of search_path visibility.  Otherwise the name is only
  * qualified if the function is not in path.
  */
static char *
format_procedure_internal(Oid procedure_oid, bool force_qualify)
{
    char* result = NULL;
    HeapTuple proctup;

    proctup = SearchSysCacheCopy1(PROCOID, ObjectIdGetDatum(procedure_oid));

    if (HeapTupleIsValid(proctup)) {
        Form_pg_proc procform = (Form_pg_proc)GETSTRUCT(proctup);
        char* proname = NameStr(procform->proname);
        int nargs = procform->pronargs;
        int i;
        char* nspname = NULL;
        StringInfoData buf;

        oidvector* proargs = ProcedureGetArgTypes(proctup);

        /* XXX no support here for bootstrap mode */

        initStringInfo(&buf);

        /*
         * Would this proc be found (given the right args) by regprocedurein?
         * If not, we need to qualify it.
         */
        if (FunctionIsVisible(procedure_oid) && !force_qualify)
            nspname = NULL;
        else
            nspname = get_namespace_name(procform->pronamespace);

        appendStringInfo(&buf, "%s(", quote_qualified_identifier(nspname, proname));
        for (i = 0; i < nargs; i++) {
            Oid thisargtype = proargs->values[i];

            if (i > 0)
                appendStringInfoChar(&buf, ',');
            appendStringInfoString(&buf, format_type_be(thisargtype));
        }
        appendStringInfoChar(&buf, ')');

        result = buf.data;

        heap_freetuple(proctup);
    } else {
        /* If OID doesn't match any pg_proc entry, return it numerically */
        result = (char*)palloc(NAMEDATALEN);
        errno_t rc = snprintf_s(result, NAMEDATALEN, NAMEDATALEN - 1, "%u", procedure_oid);
        securec_check_ss(rc, "\0", "\0");
    }

    return result;
}

/*
 * regprocedureout		- converts proc OID to "pro_name(args)"
 */
Datum regprocedureout(PG_FUNCTION_ARGS)
{
    RegProcedure proid = PG_GETARG_OID(0);
    char* result = NULL;

    if (proid == InvalidOid)
        result = pstrdup("-");
    else
        result = format_procedure(proid);

    PG_RETURN_CSTRING(result);
}

/*
 *		regprocedurerecv			- converts external binary format to regprocedure
 */
Datum regprocedurerecv(PG_FUNCTION_ARGS)
{
    /* Exactly the same as oidrecv, so share code */
    return oidrecv(fcinfo);
}

/*
 *		regproceduresend			- converts regprocedure to binary format
 */
Datum regproceduresend(PG_FUNCTION_ARGS)
{
    /* Exactly the same as oidsend, so share code */
    return oidsend(fcinfo);
}

/*
 * regoperin		- converts "oprname" to operator OID
 *
 * We also accept a numeric OID, for symmetry with the output routine.
 *
 * '0' signifies unknown (OID 0).  In all other cases, the input must
 * match an existing pg_operator entry.
 */
Datum regoperin(PG_FUNCTION_ARGS)
{
    char* opr_name_or_oid = PG_GETARG_CSTRING(0);
    Oid result = InvalidOid;
    List* names = NIL;
    FuncCandidateList clist;

    /* '0' ? */
    if (strcmp(opr_name_or_oid, "0") == 0)
        PG_RETURN_OID(InvalidOid);

    /* Numeric OID? */
    if (opr_name_or_oid[0] >= '0' && opr_name_or_oid[0] <= '9' &&
        strspn(opr_name_or_oid, "0123456789") == strlen(opr_name_or_oid)) {
        result = DatumGetObjectId(DirectFunctionCall1(oidin, CStringGetDatum(opr_name_or_oid)));
        PG_RETURN_OID(result);
    }

    /* Else it's a name, possibly schema-qualified */

    /*
     * In bootstrap mode we assume the given name is not schema-qualified, and
     * just search pg_operator for a unique match.	This is needed for
     * initializing other system catalogs (pg_namespace may not exist yet, and
     * certainly there are no schemas other than pg_catalog).
     */
    if (IsBootstrapProcessingMode()) {
        int matches = 0;
        Relation hdesc;
        ScanKeyData skey[1];
        SysScanDesc sysscan;
        HeapTuple tuple;

        ScanKeyInit(
            &skey[0], Anum_pg_operator_oprname, BTEqualStrategyNumber, F_NAMEEQ, CStringGetDatum(opr_name_or_oid));

        hdesc = heap_open(OperatorRelationId, AccessShareLock);
        sysscan = systable_beginscan(hdesc, OperatorNameNspIndexId, true, NULL, 1, skey);

        while (HeapTupleIsValid(tuple = systable_getnext(sysscan))) {
            result = HeapTupleGetOid(tuple);
            if (++matches > 1)
                break;
        }

        systable_endscan(sysscan);
        heap_close(hdesc, AccessShareLock);

        if (matches == 0)
            ereport(
                ERROR, (errcode(ERRCODE_UNDEFINED_FUNCTION), errmsg("operator does not exist: %s", opr_name_or_oid)));
        else if (matches > 1)
            ereport(ERROR,
                (errcode(ERRCODE_AMBIGUOUS_FUNCTION), errmsg("more than one operator named %s", opr_name_or_oid)));

        PG_RETURN_OID(result);
    }

    /*
     * Normal case: parse the name into components and see if it matches any
     * pg_operator entries in the current search path.
     */
    names = stringToQualifiedNameList(opr_name_or_oid);
    clist = OpernameGetCandidates(names, '\0');

    if (clist == NULL)
        ereport(ERROR, (errcode(ERRCODE_UNDEFINED_FUNCTION), errmsg("operator does not exist: %s", opr_name_or_oid)));
    else if (clist->next != NULL)
        ereport(
            ERROR, (errcode(ERRCODE_AMBIGUOUS_FUNCTION), errmsg("more than one operator named %s", opr_name_or_oid)));

    result = clist->oid;
    list_free_ext(names);

    PG_RETURN_OID(result);
}

/*
 * regoperout		- converts operator OID to "opr_name"
 */
Datum regoperout(PG_FUNCTION_ARGS)
{
    Oid oprid = PG_GETARG_OID(0);
    char* result = NULL;
    HeapTuple opertup;

    if (oprid == InvalidOid) {
        result = pstrdup("0");
        PG_RETURN_CSTRING(result);
    }

    opertup = SearchSysCache1(OPEROID, ObjectIdGetDatum(oprid));

    if (HeapTupleIsValid(opertup)) {
        Form_pg_operator operform = (Form_pg_operator)GETSTRUCT(opertup);
        char* oprname = NameStr(operform->oprname);

        /*
         * In bootstrap mode, skip the fancy namespace stuff and just return
         * the oper name.  (This path is only needed for debugging output
         * anyway.)
         */
        if (IsBootstrapProcessingMode())
            result = pstrdup(oprname);
        else {
            FuncCandidateList clist;

            /*
             * Would this oper be found (uniquely!) by regoperin? If not,
             * qualify it.
             */
            clist = OpernameGetCandidates(list_make1(makeString(oprname)), '\0');
            if (clist != NULL && clist->next == NULL && clist->oid == oprid)
                result = pstrdup(oprname);
            else {
                const char* nspname = NULL;

                nspname = get_namespace_name(operform->oprnamespace);
                nspname = quote_identifier(nspname);

                const size_t len = strlen(nspname) + strlen(oprname) + 2;
                result = (char*)palloc(len);
                errno_t ret = sprintf_s(result, len, "%s.%s", nspname, oprname);
                securec_check_ss(ret, "", "");
            }
        }

        ReleaseSysCache(opertup);
    } else {
        /*
         * If OID doesn't match any pg_operator entry, return it numerically
         */
        result = (char*)palloc(NAMEDATALEN);
        errno_t rc = snprintf_s(result, NAMEDATALEN, NAMEDATALEN - 1, "%u", oprid);
        securec_check_ss(rc, "\0", "\0");
    }

    PG_RETURN_CSTRING(result);
}

/*
 *		regoperrecv			- converts external binary format to regoper
 */
Datum regoperrecv(PG_FUNCTION_ARGS)
{
    /* Exactly the same as oidrecv, so share code */
    return oidrecv(fcinfo);
}

/*
 *		regopersend			- converts regoper to binary format
 */
Datum regopersend(PG_FUNCTION_ARGS)
{
    /* Exactly the same as oidsend, so share code */
    return oidsend(fcinfo);
}

/*
 * regoperatorin		- converts "oprname(args)" to operator OID
 *
 * We also accept a numeric OID, for symmetry with the output routine.
 *
 * '0' signifies unknown (OID 0).  In all other cases, the input must
 * match an existing pg_operator entry.
 */
Datum regoperatorin(PG_FUNCTION_ARGS)
{
    char* opr_name_or_oid = PG_GETARG_CSTRING(0);
    Oid result;
    List* names = NIL;
    int nargs;
    Oid argtypes[FUNC_MAX_ARGS];

    /* '0' ? */
    if (strcmp(opr_name_or_oid, "0") == 0)
        PG_RETURN_OID(InvalidOid);

    /* Numeric OID? */
    if (opr_name_or_oid[0] >= '0' && opr_name_or_oid[0] <= '9' &&
        strspn(opr_name_or_oid, "0123456789") == strlen(opr_name_or_oid)) {
        result = DatumGetObjectId(DirectFunctionCall1(oidin, CStringGetDatum(opr_name_or_oid)));
        PG_RETURN_OID(result);
    }

    if (u_sess->attr.attr_sql.enable_ignore_case_in_dquotes) {
        int length = strlen(opr_name_or_oid);
        int count = 0;
        if (length > 0) {
            for(int i = 0; i< length; i++) {
                if(opr_name_or_oid[i] == '\"')
                    count++;
            }
            if(count % 2 == 0)
                opr_name_or_oid = pg_strtolower(opr_name_or_oid);
        }
    }


    /*
     * Else it's a name and arguments.  Parse the name and arguments, look up
     * potential matches in the current namespace search list, and scan to see
     * which one exactly matches the given argument types.	(There will not be
     * more than one match.)
     *
     * XXX at present, this code will not work in bootstrap mode, hence this
     * datatype cannot be used for any system column that needs to receive
     * data during bootstrap.
     */
    parseNameAndArgTypes(opr_name_or_oid, true, &names, &nargs, argtypes);
    if (nargs == 1)
        ereport(ERROR,
            (errcode(ERRCODE_UNDEFINED_PARAMETER),
                errmsg("missing argument"),
                errhint("Use NONE to denote the missing argument of a unary operator.")));
    if (nargs != 2)
        ereport(ERROR,
            (errcode(ERRCODE_TOO_MANY_ARGUMENTS),
                errmsg("too many arguments"),
                errhint("Provide two argument types for operator.")));

    result = OpernameGetOprid(names, argtypes[0], argtypes[1]);

    if (!OidIsValid(result))
        ereport(ERROR, (errcode(ERRCODE_UNDEFINED_FUNCTION), errmsg("operator does not exist: %s", opr_name_or_oid)));

    PG_RETURN_OID(result);
}

/*
 * format_operator_internal		- converts operator OID to "opr_name(args)"
 *
 * This exports the useful functionality of regoperatorout for use
 * in other backend modules.  The result is a palloc'd string.
 */
char* format_operator_internal(Oid operator_oid, bool force_qualify)
{
    char* result = NULL;
    HeapTuple opertup;

    opertup = SearchSysCache1(OPEROID, ObjectIdGetDatum(operator_oid));

    if (HeapTupleIsValid(opertup)) {
        Form_pg_operator operform = (Form_pg_operator)GETSTRUCT(opertup);
        char* oprname = NameStr(operform->oprname);
        char* nspname = NULL;
        StringInfoData buf;

        /* XXX no support here for bootstrap mode */

        initStringInfo(&buf);

        /*
         * Would this oper be found (given the right args) by regoperatorin?
         * If not, we need to qualify it.
         */
        if (force_qualify || !OperatorIsVisible(operator_oid)) {
            nspname = get_namespace_name(operform->oprnamespace);
            appendStringInfo(&buf, "%s.", quote_identifier(nspname));
        }

        appendStringInfo(&buf, "%s(", oprname);

        if (operform->oprleft)
            appendStringInfo(&buf, "%s,", force_qualify ?
                            format_type_be_qualified(operform->oprleft):format_type_be(operform->oprleft));
        else
            appendStringInfo(&buf, "NONE,");

        if (operform->oprright)
            appendStringInfo(&buf, "%s)", force_qualify ?
                            format_type_be_qualified(operform->oprleft):format_type_be(operform->oprright));
        else
            appendStringInfo(&buf, "NONE)");

        result = buf.data;

        ReleaseSysCache(opertup);
    } else {
        /*
         * If OID doesn't match any pg_operator entry, return it numerically
         */
        result = (char*)palloc(NAMEDATALEN);
        errno_t rc = snprintf_s(result, NAMEDATALEN, NAMEDATALEN - 1, "%u", operator_oid);
        securec_check_ss(rc, "\0", "\0");
    }

    return result;
}

char *
format_operator(Oid operator_oid)
{
    return format_operator_internal(operator_oid, false);
}

char *
format_operator_qualified(Oid operator_oid)
{
    return format_operator_internal(operator_oid, true);
}

/*
 * regoperatorout		- converts operator OID to "opr_name(args)"
 */
Datum regoperatorout(PG_FUNCTION_ARGS)
{
    Oid oprid = PG_GETARG_OID(0);
    char* result = NULL;

    if (oprid == InvalidOid)
        result = pstrdup("0");
    else
        result = format_operator(oprid);

    PG_RETURN_CSTRING(result);
}

/*
 *		regoperatorrecv			- converts external binary format to regoperator
 */
Datum regoperatorrecv(PG_FUNCTION_ARGS)
{
    /* Exactly the same as oidrecv, so share code */
    return oidrecv(fcinfo);
}

/*
 *		regoperatorsend			- converts regoperator to binary format
 */
Datum regoperatorsend(PG_FUNCTION_ARGS)
{
    /* Exactly the same as oidsend, so share code */
    return oidsend(fcinfo);
}

void
format_operator_parts(Oid operator_oid, List **objnames, List **objargs)
{
	HeapTuple	opertup;
	Form_pg_operator oprForm;

	opertup = SearchSysCache1(OPEROID, ObjectIdGetDatum(operator_oid));
	if (!HeapTupleIsValid(opertup))
		elog(ERROR, "cache lookup failed for operator with OID %u",
			 operator_oid);

	oprForm = (Form_pg_operator) GETSTRUCT(opertup);
	*objnames = list_make2(get_namespace_name_or_temp(oprForm->oprnamespace),
						   pstrdup(NameStr(oprForm->oprname)));
	*objargs = NIL;
	if (oprForm->oprleft)
		*objargs = lappend(*objargs,
						   format_type_be_qualified(oprForm->oprleft));
	if (oprForm->oprright)
		*objargs = lappend(*objargs,
						   format_type_be_qualified(oprForm->oprright));

	ReleaseSysCache(opertup);
}

/*
 * regclassin		- converts "classname" to class OID
 *
 * We also accept a numeric OID, for symmetry with the output routine.
 *
 * '-' signifies unknown (OID 0).  In all other cases, the input must
 * match an existing pg_class entry.
 */
Datum regclassin(PG_FUNCTION_ARGS)
{
    char* class_name_or_oid = PG_GETARG_CSTRING(0);
    Oid result = InvalidOid;
    List* names = NIL;

    /* '-' ? */
    if (strcmp(class_name_or_oid, "-") == 0)
        PG_RETURN_OID(InvalidOid);

    /* Numeric OID? */
    if (class_name_or_oid[0] >= '0' && class_name_or_oid[0] <= '9' &&
        strspn(class_name_or_oid, "0123456789") == strlen(class_name_or_oid)) {
        result = DatumGetObjectId(DirectFunctionCall1(oidin, CStringGetDatum(class_name_or_oid)));
        PG_RETURN_OID(result);
    }

    /* Else it's a name, possibly schema-qualified */

    /*
     * In bootstrap mode we assume the given name is not schema-qualified, and
     * just search pg_class for a match.  This is needed for initializing
     * other system catalogs (pg_namespace may not exist yet, and certainly
     * there are no schemas other than pg_catalog).
     */
    if (IsBootstrapProcessingMode()) {
        Relation hdesc;
        ScanKeyData skey[1];
        SysScanDesc sysscan;
        HeapTuple tuple;

        ScanKeyInit(
            &skey[0], Anum_pg_class_relname, BTEqualStrategyNumber, F_NAMEEQ, CStringGetDatum(class_name_or_oid));

        hdesc = heap_open(RelationRelationId, AccessShareLock);
        sysscan = systable_beginscan(hdesc, ClassNameNspIndexId, true, NULL, 1, skey);

        if (HeapTupleIsValid(tuple = systable_getnext(sysscan)))
            result = HeapTupleGetOid(tuple);
        else
            ereport(
                ERROR, (errcode(ERRCODE_UNDEFINED_TABLE), errmsg("relation \"%s\" does not exist", class_name_or_oid)));

        /* We assume there can be only one match */

        systable_endscan(sysscan);
        heap_close(hdesc, AccessShareLock);

        PG_RETURN_OID(result);
    }

    if (u_sess->attr.attr_sql.enable_ignore_case_in_dquotes) {
        int length = strlen(class_name_or_oid);
        if(length > 0 && class_name_or_oid[0] == '\"' && class_name_or_oid[length-1] == '\"')
            class_name_or_oid = pg_strtolower(class_name_or_oid);
    }

    /*
     * Normal case: parse the name into components and see if it matches any
     * pg_class entries in the current search path.
     */
    names = stringToQualifiedNameList(class_name_or_oid);

    /* We might not even have permissions on this relation; don't lock it. */
    result = RangeVarGetRelidExtended(makeRangeVarFromNameList(names), NoLock, false, false, false, true, NULL, NULL);
    list_free_ext(names);

    PG_RETURN_OID(result);
}

/*
 * regclassout		- converts class OID to "class_name"
 */
Datum regclassout(PG_FUNCTION_ARGS)
{
    Oid classid = PG_GETARG_OID(0);
    char* result = NULL;
    HeapTuple classtup;

    if (classid == InvalidOid) {
        result = pstrdup("-");
        PG_RETURN_CSTRING(result);
    }

    classtup = SearchSysCache1(RELOID, ObjectIdGetDatum(classid));

    if (HeapTupleIsValid(classtup)) {
        Form_pg_class classform = (Form_pg_class)GETSTRUCT(classtup);
        char* classname = NameStr(classform->relname);

        /*
         * In bootstrap mode, skip the fancy namespace stuff and just return
         * the class name.	(This path is only needed for debugging output
         * anyway.)
         */
        if (IsBootstrapProcessingMode())
            result = pstrdup(classname);
        else {
            char* nspname = NULL;

            /*
             * Would this class be found by regclassin? If not, qualify it.
             */
            if (RelationIsVisible(classid))
                nspname = NULL;
            else
                nspname = get_namespace_name(classform->relnamespace);

            result = quote_qualified_identifier(nspname, classname);
        }

        ReleaseSysCache(classtup);
    } else {
        /* If OID doesn't match any pg_class entry, return it numerically */
        result = (char*)palloc(NAMEDATALEN);
        errno_t rc = snprintf_s(result, NAMEDATALEN, NAMEDATALEN - 1, "%u", classid);
        securec_check_ss(rc, "\0", "\0");
    }

    PG_RETURN_CSTRING(result);
}

/*
 *		regclassrecv			- converts external binary format to regclass
 */
Datum regclassrecv(PG_FUNCTION_ARGS)
{
    /* Exactly the same as oidrecv, so share code */
    return oidrecv(fcinfo);
}

/*
 *		regclasssend			- converts regclass to binary format
 */
Datum regclasssend(PG_FUNCTION_ARGS)
{
    /* Exactly the same as oidsend, so share code */
    return oidsend(fcinfo);
}

/*
 * regtypein		- converts "typename" to type OID
 *
 * We also accept a numeric OID, for symmetry with the output routine.
 *
 * '-' signifies unknown (OID 0).  In all other cases, the input must
 * match an existing pg_type entry.
 *
 * In bootstrap mode the name must just equal some existing name in pg_type.
 * In normal mode the type name can be specified using the full type syntax
 * recognized by the parser; for example, DOUBLE PRECISION and INTEGER[] will
 * work and be translated to the correct type names.  (We ignore any typmod
 * info generated by the parser, however.)
 */
Datum regtypein(PG_FUNCTION_ARGS)
{
    char* typ_name_or_oid = PG_GETARG_CSTRING(0);
    Oid result = InvalidOid;
    int32 typmod;

    /* '-' ? */
    if (strcmp(typ_name_or_oid, "-") == 0)
        PG_RETURN_OID(InvalidOid);

    /* Numeric OID? */
    if (typ_name_or_oid[0] >= '0' && typ_name_or_oid[0] <= '9' &&
        strspn(typ_name_or_oid, "0123456789") == strlen(typ_name_or_oid)) {
        result = DatumGetObjectId(DirectFunctionCall1(oidin, CStringGetDatum(typ_name_or_oid)));
        PG_RETURN_OID(result);
    }

    if (u_sess->attr.attr_sql.enable_ignore_case_in_dquotes) {
        int length = strlen(typ_name_or_oid);
        if(length > 0 && typ_name_or_oid[0] == '\"' && typ_name_or_oid[length-1] == '\"')
            typ_name_or_oid = pg_strtolower(typ_name_or_oid);
    }

    /* Else it's a type name, possibly schema-qualified or decorated */

    /*
     * In bootstrap mode we assume the given name is not schema-qualified, and
     * just search pg_type for a match.  This is needed for initializing other
     * system catalogs (pg_namespace may not exist yet, and certainly there
     * are no schemas other than pg_catalog).
     */
    if (IsBootstrapProcessingMode()) {
        Relation hdesc;
        ScanKeyData skey[1];
        SysScanDesc sysscan;
        HeapTuple tuple;

        ScanKeyInit(&skey[0], Anum_pg_type_typname, BTEqualStrategyNumber, F_NAMEEQ, CStringGetDatum(typ_name_or_oid));

        hdesc = heap_open(TypeRelationId, AccessShareLock);
        sysscan = systable_beginscan(hdesc, TypeNameNspIndexId, true, NULL, 1, skey);

        if (HeapTupleIsValid(tuple = systable_getnext(sysscan)))
            result = HeapTupleGetOid(tuple);
        else
            ereport(ERROR, (errcode(ERRCODE_UNDEFINED_OBJECT), errmsg("type \"%s\" does not exist", typ_name_or_oid)));

        /* We assume there can be only one match */

        systable_endscan(sysscan);
        heap_close(hdesc, AccessShareLock);

        PG_RETURN_OID(result);
    }

    /*
     * Normal case: invoke the full parser to deal with special cases such as
     * array syntax.
     */
    parseTypeString(typ_name_or_oid, &result, &typmod);

    PG_RETURN_OID(result);
}

/*
 * regtypeout		- converts type OID to "typ_name"
 */
Datum regtypeout(PG_FUNCTION_ARGS)
{
    Oid typid = PG_GETARG_OID(0);
    char* result = NULL;
    HeapTuple typetup;

    if (typid == InvalidOid) {
        result = pstrdup("-");
        PG_RETURN_CSTRING(result);
    }

    typetup = SearchSysCache1(TYPEOID, ObjectIdGetDatum(typid));

    if (HeapTupleIsValid(typetup)) {
        Form_pg_type typeform = (Form_pg_type)GETSTRUCT(typetup);

        /*
         * In bootstrap mode, skip the fancy namespace stuff and just return
         * the type name.  (This path is only needed for debugging output
         * anyway.)
         */
        if (IsBootstrapProcessingMode()) {
            char* typname = NameStr(typeform->typname);

            result = pstrdup(typname);
        } else
            result = format_type_be(typid);

        ReleaseSysCache(typetup);
    } else {
        /* If OID doesn't match any pg_type entry, return it numerically */
        result = (char*)palloc(NAMEDATALEN);
        errno_t rc = snprintf_s(result, NAMEDATALEN, NAMEDATALEN - 1, "%u", typid);
        securec_check_ss(rc, "\0", "\0");
    }

    PG_RETURN_CSTRING(result);
}

/*
 *		regtyperecv			- converts external binary format to regtype
 */
Datum regtyperecv(PG_FUNCTION_ARGS)
{
    /* Exactly the same as oidrecv, so share code */
    return oidrecv(fcinfo);
}

/*
 *		regtypesend			- converts regtype to binary format
 */
Datum regtypesend(PG_FUNCTION_ARGS)
{
    /* Exactly the same as oidsend, so share code */
    return oidsend(fcinfo);
}

/*
 * regconfigin		- converts "tsconfigname" to tsconfig OID
 *
 * We also accept a numeric OID, for symmetry with the output routine.
 *
 * '-' signifies unknown (OID 0).  In all other cases, the input must
 * match an existing pg_ts_config entry.
 *
 * This function is not needed in bootstrap mode, so we don't worry about
 * making it work then.
 */
Datum regconfigin(PG_FUNCTION_ARGS)
{
    char* cfg_name_or_oid = PG_GETARG_CSTRING(0);
    Oid result;
    List* names = NIL;

    /* '-' ? */
    if (strcmp(cfg_name_or_oid, "-") == 0)
        PG_RETURN_OID(InvalidOid);

    /* Numeric OID? */
    if (cfg_name_or_oid[0] >= '0' && cfg_name_or_oid[0] <= '9' &&
        strspn(cfg_name_or_oid, "0123456789") == strlen(cfg_name_or_oid)) {
        result = DatumGetObjectId(DirectFunctionCall1(oidin, CStringGetDatum(cfg_name_or_oid)));
        PG_RETURN_OID(result);
    }

    if (u_sess->attr.attr_sql.enable_ignore_case_in_dquotes) {
        int length = strlen(cfg_name_or_oid);
        if(length > 0 && cfg_name_or_oid[0] == '\"' && cfg_name_or_oid[length-1] == '\"')
            cfg_name_or_oid = pg_strtolower(cfg_name_or_oid);
    }

    /*
     * Normal case: parse the name into components and see if it matches any
     * pg_ts_config entries in the current search path.
     */
    names = stringToQualifiedNameList(cfg_name_or_oid);

    result = get_ts_config_oid(names, false);
    list_free_ext(names);

    PG_RETURN_OID(result);
}

/*
 * regconfigout		- converts tsconfig OID to "tsconfigname"
 */
Datum regconfigout(PG_FUNCTION_ARGS)
{
    Oid cfgid = PG_GETARG_OID(0);
    char* result = NULL;
    HeapTuple cfgtup;

    if (cfgid == InvalidOid) {
        result = pstrdup("-");
        PG_RETURN_CSTRING(result);
    }

    cfgtup = SearchSysCache1(TSCONFIGOID, ObjectIdGetDatum(cfgid));

    if (HeapTupleIsValid(cfgtup)) {
        Form_pg_ts_config cfgform = (Form_pg_ts_config)GETSTRUCT(cfgtup);
        char* cfgname = NameStr(cfgform->cfgname);
        char* nspname = NULL;

        /*
         * Would this config be found by regconfigin? If not, qualify it.
         */
        if (TSConfigIsVisible(cfgid))
            nspname = NULL;
        else
            nspname = get_namespace_name(cfgform->cfgnamespace);

        result = quote_qualified_identifier(nspname, cfgname);

        ReleaseSysCache(cfgtup);
    } else {
        /* If OID doesn't match any pg_ts_config row, return it numerically */
        result = (char*)palloc(NAMEDATALEN);
        errno_t rc = snprintf_s(result, NAMEDATALEN, NAMEDATALEN - 1, "%u", cfgid);
        securec_check_ss(rc, "\0", "\0");
    }

    PG_RETURN_CSTRING(result);
}

/*
 *		regconfigrecv			- converts external binary format to regconfig
 */
Datum regconfigrecv(PG_FUNCTION_ARGS)
{
    /* Exactly the same as oidrecv, so share code */
    return oidrecv(fcinfo);
}

/*
 *		regconfigsend			- converts regconfig to binary format
 */
Datum regconfigsend(PG_FUNCTION_ARGS)
{
    /* Exactly the same as oidsend, so share code */
    return oidsend(fcinfo);
}

/*
 * regdictionaryin		- converts "tsdictionaryname" to tsdictionary OID
 *
 * We also accept a numeric OID, for symmetry with the output routine.
 *
 * '-' signifies unknown (OID 0).  In all other cases, the input must
 * match an existing pg_ts_dict entry.
 *
 * This function is not needed in bootstrap mode, so we don't worry about
 * making it work then.
 */
Datum regdictionaryin(PG_FUNCTION_ARGS)
{
    char* dict_name_or_oid = PG_GETARG_CSTRING(0);
    Oid result;
    List* names = NIL;

    /* '-' ? */
    if (strcmp(dict_name_or_oid, "-") == 0)
        PG_RETURN_OID(InvalidOid);

    /* Numeric OID? */
    if (dict_name_or_oid[0] >= '0' && dict_name_or_oid[0] <= '9' &&
        strspn(dict_name_or_oid, "0123456789") == strlen(dict_name_or_oid)) {
        result = DatumGetObjectId(DirectFunctionCall1(oidin, CStringGetDatum(dict_name_or_oid)));
        PG_RETURN_OID(result);
    }

    if (u_sess->attr.attr_sql.enable_ignore_case_in_dquotes) {
        int length = strlen(dict_name_or_oid);
        if(length > 0 && dict_name_or_oid[0] == '\"' && dict_name_or_oid[length-1] == '\"')
            dict_name_or_oid = pg_strtolower(dict_name_or_oid);
    }

    /*
     * Normal case: parse the name into components and see if it matches any
     * pg_ts_dict entries in the current search path.
     */
    names = stringToQualifiedNameList(dict_name_or_oid);

    result = get_ts_dict_oid(names, false);
    list_free_ext(names);

    PG_RETURN_OID(result);
}

/*
 * regdictionaryout		- converts tsdictionary OID to "tsdictionaryname"
 */
Datum regdictionaryout(PG_FUNCTION_ARGS)
{
    Oid dictid = PG_GETARG_OID(0);
    char* result = NULL;
    HeapTuple dicttup;

    if (dictid == InvalidOid) {
        result = pstrdup("-");
        PG_RETURN_CSTRING(result);
    }

    dicttup = SearchSysCache1(TSDICTOID, ObjectIdGetDatum(dictid));

    if (HeapTupleIsValid(dicttup)) {
        Form_pg_ts_dict dictform = (Form_pg_ts_dict)GETSTRUCT(dicttup);
        char* dictname = NameStr(dictform->dictname);
        char* nspname = NULL;

        /*
         * Would this dictionary be found by regdictionaryin? If not, qualify
         * it.
         */
        if (TSDictionaryIsVisible(dictid))
            nspname = NULL;
        else
            nspname = get_namespace_name(dictform->dictnamespace);

        result = quote_qualified_identifier(nspname, dictname);

        ReleaseSysCache(dicttup);
    } else {
        /* If OID doesn't match any pg_ts_dict row, return it numerically */
        result = (char*)palloc(NAMEDATALEN);
        errno_t rc = snprintf_s(result, NAMEDATALEN, NAMEDATALEN - 1, "%u", dictid);
        securec_check_ss(rc, "\0", "\0");
    }

    PG_RETURN_CSTRING(result);
}

/*
 *		regdictionaryrecv	- converts external binary format to regdictionary
 */
Datum regdictionaryrecv(PG_FUNCTION_ARGS)
{
    /* Exactly the same as oidrecv, so share code */
    return oidrecv(fcinfo);
}

/*
 *		regdictionarysend	- converts regdictionary to binary format
 */
Datum regdictionarysend(PG_FUNCTION_ARGS)
{
    /* Exactly the same as oidsend, so share code */
    return oidsend(fcinfo);
}

/*
 * text_regclass: convert text to regclass
 *
 * This could be replaced by CoerceViaIO, except that we need to treat
 * text-to-regclass as an implicit cast to support legacy forms of nextval()
 * and related functions.
 */
Datum text_regclass(PG_FUNCTION_ARGS)
{
    text* relname = PG_GETARG_TEXT_P(0);
    Oid result;
    RangeVar* rv = NULL;

    rv = makeRangeVarFromNameList(textToQualifiedNameList(relname));

    /* We might not even have permissions on this relation; don't lock it. */
    result = RangeVarGetRelid(rv, NoLock, false);

    PG_RETURN_OID(result);
}

/*
 * Given a C string, parse it into a qualified-name list.
 */
List* stringToQualifiedNameList(const char* string)
{
    char* rawname = NULL;
    List* result = NIL;
    List* namelist = NIL;
    ListCell* l = NULL;

    /* We need a modifiable copy of the input string. */
    rawname = pstrdup(string);

    if (!SplitIdentifierString(rawname, '.', &namelist))
        ereport(ERROR, (errcode(ERRCODE_INVALID_NAME), errmsg("invalid name syntax")));

    if (namelist == NIL)
        ereport(ERROR, (errcode(ERRCODE_INVALID_NAME), errmsg("invalid name syntax")));

    foreach (l, namelist) {
        char* curname = (char*)lfirst(l);

        result = lappend(result, makeString(pstrdup(curname)));
    }

    pfree_ext(rawname);
    list_free_ext(namelist);

    return result;
}

/*****************************************************************************
 *	 SUPPORT ROUTINES														 *
 *****************************************************************************/

/*
 * Given a C string, parse it into a qualified function or operator name
 * followed by a parenthesized list of type names.	Reduce the
 * type names to an array of OIDs (returned into *nargs and *argtypes;
 * the argtypes array should be of size FUNC_MAX_ARGS).  The function or
 * operator name is returned to *names as a List of Strings.
 *
 * If allowNone is TRUE, accept "NONE" and return it as InvalidOid (this is
 * for unary operators).
 */
static void parseNameAndArgTypes(const char* string, bool allowNone, List** names, int* nargs, Oid* argtypes)
{
    char* rawname = NULL;
    char* ptr = NULL;
    char* ptr2 = NULL;
    char* typname = NULL;
    bool in_quote = false;
    bool had_comma = false;
    int paren_count;
    Oid typeId;
    int32 typmod;

    /* We need a modifiable copy of the input string. */
    rawname = pstrdup(string);

    /* Scan to find the expected left paren; mustn't be quoted */
    in_quote = false;
    for (ptr = rawname; *ptr; ptr++) {
        if (*ptr == '"')
            in_quote = !in_quote;
        else if (*ptr == '(' && !in_quote)
            break;
    }
    if (*ptr == '\0')
        ereport(ERROR, (errcode(ERRCODE_INVALID_TEXT_REPRESENTATION), errmsg("expected a left parenthesis")));

    /* Separate the name and parse it into a list */
    *ptr++ = '\0';
    *names = stringToQualifiedNameList(rawname);

    /* Check for the trailing right parenthesis and remove it */
    ptr2 = ptr + strlen(ptr);
    while (--ptr2 > ptr) {
        if (!isspace((unsigned char)*ptr2)) {
            break;
        }
    }
    if (*ptr2 != ')')
        ereport(ERROR, (errcode(ERRCODE_INVALID_TEXT_REPRESENTATION), errmsg("expected a right parenthesis")));

    *ptr2 = '\0';

    /* Separate the remaining string into comma-separated type names */
    *nargs = 0;
    had_comma = false;

    for (;;) {
        /* allow leading whitespace */
        while (isspace((unsigned char)*ptr)) {
            ptr++;
        }
        if (*ptr == '\0') {
            /* End of string.  Okay unless we had a comma before. */
            if (had_comma)
                ereport(ERROR, (errcode(ERRCODE_INVALID_TEXT_REPRESENTATION), errmsg("expected a type name")));
            break;
        }
        typname = ptr;
        /* Find end of type name --- end of string or comma */
        /* ... but not a quoted or parenthesized comma */
        in_quote = false;
        paren_count = 0;
        for (; *ptr; ptr++) {
            if (*ptr == '"')
                in_quote = !in_quote;
            else if (*ptr == ',' && !in_quote && paren_count == 0)
                break;
            else if (!in_quote) {
                switch (*ptr) {
                    case '(':
                    case '[':
                        paren_count++;
                        break;
                    case ')':
                    case ']':
                        paren_count--;
                        break;
                    default:
                        break;
                }
            }
        }
        if (in_quote || paren_count != 0)
            ereport(ERROR, (errcode(ERRCODE_INVALID_TEXT_REPRESENTATION), errmsg("improper type name")));

        ptr2 = ptr;
        if (*ptr == ',') {
            had_comma = true;
            *ptr++ = '\0';
        } else {
            had_comma = false;
            Assert(*ptr == '\0');
        }
        /* Lop off trailing whitespace */
        while (--ptr2 >= typname) {
            if (!isspace((unsigned char)*ptr2)) {
                break;
            }
            *ptr2 = '\0';
        }

        if (allowNone && pg_strcasecmp(typname, "none") == 0) {
            /* Special case for NONE */
            typeId = InvalidOid;
            typmod = -1;
        } else {
            /* Use full parser to resolve the type name */
            parseTypeString(typname, &typeId, &typmod);
        }
        if (*nargs >= FUNC_MAX_ARGS)
            ereport(ERROR, (errcode(ERRCODE_TOO_MANY_ARGUMENTS), errmsg("too many arguments")));

        argtypes[*nargs] = typeId;
        (*nargs)++;
    }

    pfree_ext(rawname);
}

/*****************************************************************************
 * Non-throwing lookups for to_reg* on missing or ambiguous objects.
 *
 * PostgreSQL passes an ErrorSaveContext to reg*in. The openGauss input
 * functions report ERROR on a miss and are also used by casts and bootstrap.
 * Keep those paths unchanged. Use the same catalog lookups here and return
 * NULL for ordinary misses. Permission and SQL parser errors still propagate.
 *****************************************************************************/

/*
 * Bare decimal digits denote an OID, even if there is no catalog entry.
 * An overflowing sequence is still numeric and must not be retried as a
 * name. Keep overflow separate from an explicit zero.
 */
static bool ParseNumericOid(const char* input, Oid* result, bool* overflow)
{
    if (*input < '0' || *input > '9' || input[strspn(input, "0123456789")] != '\0') {
        return false;
    }
    errno = 0;
    /* Base 10 preserves the openGauss decimal OID convention, including leading zeroes. */
    uint64 value = pg_strtouint64(input, NULL, 10);
    *overflow = errno != 0 || value > OID_MAX;
    *result = *overflow ? InvalidOid : (Oid)value;
    return true;
}

/* A dash is the unknown-OID marker except in operator names. */
static bool ParseDashOrOid(const char* input, Oid* result, bool* overflow)
{
    if (strcmp(input, "-") == 0) {
        *result = InvalidOid;
        return true;
    }
    return ParseNumericOid(input, result, overflow);
}

/* A multibyte character can contain an ASCII uppercase byte in GBK and GB18030. */
static void FoldRegIdentifier(char* name)
{
    const char* end = name + strlen(name);
    while (name < end) {
        int len = GetSafeMbCharLength(name, end - name);
        if (len == 1) {
            *name = pg_tolower((unsigned char)*name);
        }
        name += len;
    }
}

/*
 * stringToQualifiedNameList reports malformed input as an error. Use its
 * underlying splitter on the private text_to_cstring buffer instead. Each
 * String points into that buffer and is consumed before the caller frees it.
 */
static List* RegNameList(char* name, bool isCollation = false)
{
    List* names = NIL;
    bool foldQuoted = u_sess->attr.attr_sql.enable_ignore_case_in_dquotes;
    if (!SplitIdentifierString(name, '.', &names, !foldQuoted || isCollation)) {
        list_free_ext(names);
        return NIL;
    }

    ListCell* cell = NULL;
    foreach (cell, names) {
        char* part = (char*)lfirst(cell);
        /* Try the original spelling of quoted collations such as "C" first. */
        if (foldQuoted && (!isCollation || cell != list_tail(names))) {
            FoldRegIdentifier(part);
        }
        lfirst(cell) = makeString(part);
    }
    return names;
}

/* A three-part name can qualify a member or start with the database name. */
struct RegNamePrefix {
    const char* schema;
    char* package;
    char* type;
    bool retryAsSchema;
};

/* Resolve the prefix before checking schema visibility or member privileges. */
static bool ResolveRegNamePrefix(List* names, ObjectType kind, RegNamePrefix& prefix)
{
    int parts = list_length(names);
    bool packageQualified = false;
    /* Only 3 parts can mean either schema.package.object or database.schema.object. */
    if (parts == 3 && kind != OBJECT_TABLE) {
        char* nsp = NULL;
        char* object = NULL;
        DeconstructQualifiedName(names, &nsp, &object, &prefix.package, &prefix.type);
        /*
         * DeconstructQualifiedName can treat ordinary row types as method
         * owners, or find a package on the search path if the schema is
         * absent. Only an actual member qualifier takes precedence.
         */
        if (prefix.package != NULL || prefix.type != NULL) {
            Oid ownerNsp = get_namespace_oid(prefix.schema, true);
            if (prefix.type != NULL && (!OidIsValid(ownerNsp) ||
                get_typtype(get_typeoid(ownerNsp, prefix.type)) != TYPTYPE_ABSTRACT_OBJECT)) {
                prefix.type = NULL;
            }
            packageQualified = OidIsValid(ownerNsp) && (prefix.type != NULL ||
                (prefix.package != NULL && OidIsValid(PackageNameGetOid(prefix.package, ownerNsp))));
            prefix.retryAsSchema = !packageQualified;
        }
    }
    if (packageQualified && (kind == OBJECT_FUNCTION || kind == OBJECT_TYPE)) {
        return true;
    }

    /* Operators and collations always require the database check, even for a package name. */
    char* database = get_and_check_db_name(u_sess->proc_cxt.MyDatabaseId, true);
    bool current = strcmp(prefix.schema, database) == 0;
    pfree_ext(database);
    /* PostgreSQL rejects 4 parts as malformed before reporting a cross-database reference. */
    if (!current && parts == 4) {
        ereport(ERROR, (errcode(ERRCODE_SYNTAX_ERROR),
            errmsg("improper qualified name (too many dotted names): %s", NameListToString(names))));
    }
    if (!current) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("cross-database references are not implemented: %s", NameListToString(names))));
    }
    if (packageQualified) {
        return false;
    }
    prefix.schema = strVal(lsecond(names));
    /* In a 4-part database.schema.package.object name the package follows the schema. */
    if (parts == 4) {
        prefix.package = strVal(lthird(names));
    }
    return true;
}

/* Adding or removing a database prefix must not redirect lookup to a package or method. */
static bool RegSchemaMatches(List* names, const char* schema)
{
    char* nsp = NULL;
    char* object = NULL;
    char* package = NULL;
    char* type = NULL;
    DeconstructQualifiedName(names, &nsp, &object, &package, &type);
    return package == NULL && type == NULL && nsp != NULL && strcmp(nsp, schema) == 0;
}

/* Validate a member of a package or object type and record its owner for routine lookup. */
static bool RegMemberCanResolve(List* names, const RegNamePrefix& prefix, Oid nspid, ObjectAddress* qualifier)
{
    if (prefix.type != NULL) {
        Oid typeOid = get_typeoid(nspid, prefix.type);
        if (qualifier == NULL || get_typtype(typeOid) != TYPTYPE_ABSTRACT_OBJECT) {
            return false;
        }
        ObjectAddressSet(*qualifier, TypeRelationId, typeOid);
        return true;
    }
    Oid pkgOid = PackageNameGetOid(prefix.package, nspid);
    if (!OidIsValid(pkgOid)) {
        return false;
    }
    if (qualifier != NULL) {
        ObjectAddressSet(*qualifier, PackageRelationId, pkgOid);
        return true;
    }
    /*
     * LookupTypeName can fall back to a synonym or the search path after
     * a package miss. Require a member before checking arrays and modifiers.
     */
    return OidIsValid(LookupTypeInPackage(names, strVal(llast(names)), pkgOid, nspid));
}

/* Disambiguate schema.object, package.member and type.method on the search path. */
static bool RegTwoPartNameCanResolve(List*& names, Oid nspid, ObjectType kind, ObjectAddress* qualifier)
{
    char* schema = strVal(linitial(names));
    /* DeconstructQualifiedName considers packages before expanding pg_temp. */
    Oid pkgNamespace = strcmp(schema, "pg_temp") == 0 ? InvalidOid : nspid;
    if (OidIsValid(PackageNameGetOid(schema, pkgNamespace))) {
        if (kind != OBJECT_FUNCTION && kind != OBJECT_TYPE) {
            return false;
        }
        /* An unqualified package uses the search path for member lookup. */
        RegNamePrefix prefix = {NULL, schema, NULL, false};
        return RegMemberCanResolve(names, prefix, InvalidOid, qualifier);
    }
    Oid typeOid = TypenameGetTypid(schema);
    if (OidIsValid(typeOid) && get_typtype(typeOid) == TYPTYPE_ABSTRACT_OBJECT) {
        /* Include the type's schema so FuncnameGetCandidates excludes unrelated routines. */
        if (kind != OBJECT_FUNCTION) {
            return false;
        }
        ObjectAddressSet(*qualifier, TypeRelationId, typeOid);
        names = lappend(get_typename_with_schema(typeOid), lsecond(names));
        return true;
    }
    if (!OidIsValid(nspid)) {
        return false;
    }
    /*
     * A two-part name makes DeconstructQualifiedName try the schema as a
     * type, which can raise an error for a real schema named "line".
     * Normal lookup still checks USAGE on the qualified schema.
     */
    if (OidIsValid(typeOid) && typeOid < FirstNormalObjectId) {
        char* database = get_and_check_db_name(u_sess->proc_cxt.MyDatabaseId, true);
        List* qualified = list_make3(makeString(database), linitial(names), lsecond(names));
        if (RegSchemaMatches(qualified, schema)) {
            names = qualified;
        }
    }
    return true;
}

/*
 * Several name lookups still call LookupExplicitNamespace in strict mode.
 * For to_reg* only, screen out missing schemas and temporary schemas owned
 * by other sessions. Existing schemas still require the usual USAGE checks.
 */
static bool RegNameCanResolve(List*& names, ObjectType kind, ObjectAddress* qualifier = NULL)
{
    Assert((kind == OBJECT_FUNCTION) == (qualifier != NULL));
    int parts = list_length(names);
    if (parts <= 1) {
        return parts == 1;
    }
    bool allowPackage = kind == OBJECT_FUNCTION || kind == OBJECT_TYPE;
    /* At most 3 parts for database.schema.object, or 4 with an explicit package. */
    if (parts > (allowPackage ? 4 : 3)) {
        ereport(ERROR, (errcode(ERRCODE_SYNTAX_ERROR),
            errmsg("improper qualified name (too many dotted names): %s", NameListToString(names))));
    }
    RegNamePrefix prefix = {strVal(linitial(names)), NULL, NULL, false};
    /* From 3 parts on, the first identifier can be a database name. */
    if (parts >= 3 && !ResolveRegNamePrefix(names, kind, prefix)) {
        return false;
    }
    const char* schema = prefix.schema;
    Oid nspid = LookupNamespaceNoError(schema);
    if (OidIsValid(nspid) && isTempNamespaceName(schema) && !isTempNamespace(nspid)) {
        return false;
    }
    /* A package called pg_temp must not hide a 2-part temporary row type name. */
    if (kind == OBJECT_TYPE && (parts == 2 || prefix.retryAsSchema) && strcmp(schema, "pg_temp") == 0 &&
        OidIsValid(nspid) && OidIsValid(get_typeoid(nspid, strVal(llast(names))))) {
        char* tempSchema = get_namespace_name(nspid);
        if (tempSchema == NULL) {
            return false;
        }
        names = list_make2(makeString(tempSchema), llast(names));
        return true;
    }
    if (prefix.retryAsSchema) {
        /* Strip the verified local database only after checking schema USAGE. */
        if (!OidIsValid(nspid)) {
            return false;
        }
        (void)LookupExplicitNamespace(schema);
        names = list_make2(lsecond(names), lthird(names));
        return RegSchemaMatches(names, schema);
    }
    /* Only 2-part non-table names can refer to members via the search path. */
    if (parts == 2 && kind != OBJECT_TABLE) {
        return RegTwoPartNameCanResolve(names, nspid, kind, qualifier);
    }
    if (!OidIsValid(nspid) || !allowPackage || (prefix.package == NULL && prefix.type == NULL)) {
        return OidIsValid(nspid);
    }
    /* Check USAGE before testing for a member in an explicit schema. */
    return RegMemberCanResolve(names, prefix, LookupExplicitNamespace(schema), qualifier);
}

/* Only accept a single, unaliased cast of NULL and no additional SQL clauses. */
static TypeName* ExtractRegTypeName(List* trees, List* locations, bool foldQuoted)
{
    /* The grammar drops empty statements. Reject even a trailing delimiter,
     * but leave semicolons inside quoted identifiers and comments alone. */
    if (locations != NIL || list_length(trees) != 1) {
        return NULL;
    }
    SelectStmt* stmt = (SelectStmt*)linitial(trees);
    if (stmt == NULL || !IsA(stmt, SelectStmt) || stmt->op != SETOP_NONE || list_length(stmt->targetList) != 1 ||
        stmt->distinctClause != NIL || stmt->intoClause != NULL || stmt->fromClause != NIL ||
        stmt->startWithClause != NULL || stmt->whereClause != NULL || stmt->groupClause != NIL ||
        stmt->havingClause != NULL || stmt->windowClause != NIL || stmt->withClause != NULL ||
        stmt->valuesLists != NIL || stmt->sortClause != NIL || stmt->limitOffset != NULL ||
        stmt->limitCount != NULL || stmt->lockingClause != NIL) {
        return NULL;
    }
    ResTarget* target = (ResTarget*)linitial(stmt->targetList);
    if (target == NULL || !IsA(target, ResTarget) || target->name != NULL || target->indirection != NIL ||
        target->val == NULL || !IsA(target->val, TypeCast)) {
        return NULL;
    }
    TypeCast* cast = (TypeCast*)target->val;
    TypeName* typeName = cast->typname;
    if (cast->arg == NULL || !IsA(cast->arg, A_Const) || typeName == NULL || !IsA(typeName, TypeName)) {
        return NULL;
    }

    if (foldQuoted) {
        ListCell* cell = NULL;
        foreach (cell, typeName->names) {
            char* part = pstrdup(strVal(lfirst(cell)));
            FoldRegIdentifier(part);
            lfirst(cell) = makeString(part);
        }
    }
    return typeName;
}

/*
 * Use the database's raw SQL parser for aliases, arrays and modifiers.
 * Unlike PostgreSQL's type-only grammar, a SELECT can accept extra clauses.
 * Return NULL for a malformed tree so the caller can report a syntax error.
 * Only inspect the tree. Never analyze or execute the synthetic statement.
 */
static TypeName* ParseRegTypeName(const char* name)
{
    StringInfoData buf;
    initStringInfo(&buf);
    /*
     * Keep the declaration inside an expression. A top-level FOR READ ONLY
     * would leave no trace in the SELECT tree. End any line comment before
     * closing the expression.
     */
    appendStringInfo(&buf, "SELECT (NULL::%s\n)", name);

    ErrorContextCallback context;
    SetupTypeNameErrorContext(&context, name);

    List* trees = NIL;
    List* locations = NIL;
    int encoding = GetDatabaseEncoding();
    bool foldQuoted = u_sess->attr.attr_sql.enable_ignore_case_in_dquotes && strchr(name, '"') != NULL &&
        (encoding == PG_GBK || encoding == PG_GB18030 || encoding == PG_GB18030_2022);
    if (foldQuoted) {
        /*
         * The grammar folds quoted identifiers byte by byte. Preserve their
         * spelling until we can fold whole characters, restoring the session
         * setting even on a parser error.
         */
        PG_TRY();
        {
            u_sess->attr.attr_sql.enable_ignore_case_in_dquotes = false;
            trees = GetRawParser()(buf.data, &locations);
            u_sess->attr.attr_sql.enable_ignore_case_in_dquotes = true;
        }
        PG_CATCH();
        {
            u_sess->attr.attr_sql.enable_ignore_case_in_dquotes = true;
            PG_RE_THROW();
        }
        PG_END_TRY();
    } else {
        trees = GetRawParser()(buf.data, &locations);
    }
    t_thrd.log_cxt.error_context_stack = context.previous;
    pfree_ext(buf.data);

    return ExtractRegTypeName(trees, locations, foldQuoted);
}

/*
 * LookupTypeName validates modifiers and may return an undefined shell.
 * Avoid the strict parseTypeString path and its PL/pgSQL error handling.
 */
static Oid LookupRegType(const char* name, int32* typmod = NULL)
{
    /* Only to_regtype accepts a numeric OID, before it calls this parser. */
    if (name[strspn(name, " \t\n\r\f\v")] == '\0') {
        return InvalidOid;
    }
    TypeName* typeName = ParseRegTypeName(name);
    /* Reject non-type SQL and PL/pgSQL references before looking up any object. */
    if (typeName == NULL || typeName->pct_type || typeName->pct_rowtype) {
        ereport(ERROR, (errcode(ERRCODE_SYNTAX_ERROR), errmsg("invalid type name \"%s\"", name)));
    }
    /* PostgreSQL treats SETOF as a failed scalar lookup, not a grammar error. */
    if (typeName->setof || (typeName->names != NIL && !RegNameCanResolve(typeName->names, OBJECT_TYPE))) {
        return InvalidOid;
    }
    Type type = LookupTypeName(NULL, typeName, typmod, false);
    if (!HeapTupleIsValid(type)) {
        return InvalidOid;
    }
    Oid result = ((Form_pg_type)GETSTRUCT(type))->typisdefined ? typeTypeId(type) : InvalidOid;
    ReleaseSysCache(type);
    return result;
}

/*
 * Read one argument in place. A comma in a quoted name or numeric(8,2)
 * is part of the type. A bracket may be the trailing byte of a GBK character.
 * Leave ptr at the separator or at the end of the list.
 */
static char* ReadRegArgument(char*& ptr, const char* end)
{
    char* arg = ptr;
    int depth = 0;
    bool quoted = false;
    while (ptr < end) {
        if (*ptr == '"') {
            quoted = !quoted;
        }
        if (!quoted) {
            if (*ptr == ',' && depth == 0) {
                break;
            }
            if (*ptr == '(' || *ptr == '[') {
                ++depth;
            } else if (*ptr == ')' || *ptr == ']') {
                /* Let the type parser diagnose misplaced but balanced delimiters. */
                --depth;
            }
        }
        ptr += GetSafeMbCharLength(ptr, end - ptr);
    }
    if (quoted || depth != 0) {
        return NULL;
    }
    char* argEnd = ptr;
    while (argEnd > arg && isspace((unsigned char)argEnd[-1])) {
        --argEnd;
    }
    if (arg == argEnd) {
        return NULL;
    }
    *argEnd = '\0';
    return arg;
}

/* A quoted routine name may itself contain parentheses. */
static char* FindRegSignatureStart(char* ptr, const char* end)
{
    bool quoted = false;
    while (ptr < end) {
        if (*ptr == '"') {
            quoted = !quoted;
        } else if (*ptr == '(' && !quoted) {
            return ptr;
        }
        ptr += GetSafeMbCharLength(ptr, end - ptr);
    }
    return NULL;
}

/*
 * Follow parseNameAndArgTypes for function and operator signatures. The
 * strict parser raises ERROR on a malformed list or a missing argument type.
 * Here only an explicit NONE can stand for a unary operator's absent side.
 * The caller owns the writable signature and the argument array.
 */
static List* ParseRegSignature(char* signature, bool isOperator, int* nargs, Oid* argtypes)
{
    char* end = signature + strlen(signature);
    char* ptr = FindRegSignatureStart(signature, end);
    if (ptr == NULL) {
        return NIL;
    }
    *ptr++ = '\0';
    List* names = RegNameList(signature);
    while (end > ptr && isspace((unsigned char)end[-1])) {
        --end;
    }
    /* Validate argument types before checking name depth and arity. */
    if (names == NIL || end == ptr || end[-1] != ')') {
        return NIL;
    }
    *--end = '\0';
    *nargs = 0;

    while (ptr < end) {
        while (ptr < end && isspace((unsigned char)*ptr)) {
            ++ptr;
        }
        if (ptr == end) {
            break;
        }
        if (*nargs >= FUNC_MAX_ARGS) {
            return NIL;
        }
        char* arg = ReadRegArgument(ptr, end);
        if (arg == NULL) {
            return NIL;
        }
        Oid typeId = InvalidOid;
        if (!isOperator || pg_strcasecmp(arg, "none") != 0) {
            typeId = LookupRegType(arg);
            if (!OidIsValid(typeId)) {
                return NIL;
            }
        }
        /* Parse surplus operands for errors, but an operator has only 2 slots. */
        if (!isOperator || *nargs < 2) {
            argtypes[*nargs] = typeId;
        }
        ++*nargs;
        if (ptr == end) {
            return names;
        }
        ++ptr;
    }
    /* An empty list is valid, a trailing comma is not. */
    return *nargs == 0 ? names : NIL;
}

/*
 * to_regclass - resolve a relation using the normal search path, including
 * temporary tables and synonyms. A missing relation yields NULL.
 */
Datum to_regclass(PG_FUNCTION_ARGS)
{
    char* name = text_to_cstring(PG_GETARG_TEXT_PP(0));
    Oid result = InvalidOid;
    bool overflow = false;

    bool numeric = ParseDashOrOid(name, &result, &overflow);
    if (!numeric) {
        List* names = RegNameList(name);
        if (RegNameCanResolve(names, OBJECT_TABLE)) {
            /*
             * As in regclassin, do not lock a relation on which the caller
             * may lack privileges. An unsupported synonym can yield both a
             * target OID and an error detail when missing_ok is true.
             */
            StringInfoData detail;
            initStringInfo(&detail);
            result = RangeVarGetRelidExtended(makeRangeVarFromNameList(names), NoLock, true, false, false, true,
                NULL, NULL, &detail);
            if (detail.len != 0) {
                result = InvalidOid;
            }
            pfree_ext(detail.data);
        }
    }
    pfree_ext(name);
    if (overflow || (!numeric && !OidIsValid(result))) {
        PG_RETURN_NULL();
    }
    PG_RETURN_OID(result);
}

/* to_regtype - resolve a type declaration like regtypein, returning NULL on a miss. */
Datum to_regtype(PG_FUNCTION_ARGS)
{
    char* name = text_to_cstring(PG_GETARG_TEXT_PP(0));
    Oid result = InvalidOid;
    bool overflow = false;

    bool numeric = ParseDashOrOid(name, &result, &overflow);
    if (!numeric) {
        result = LookupRegType(name);
    }
    pfree_ext(name);
    if (overflow || (!numeric && !OidIsValid(result))) {
        PG_RETURN_NULL();
    }
    PG_RETURN_OID(result);
}

/*
 * to_regtypemod - return the modifier of a SQL type declaration.
 * An unmodified type has modifier -1. A missing type yields NULL.
 */
Datum to_regtypemod(PG_FUNCTION_ARGS)
{
    int32 typmod = -1;
    char* name = text_to_cstring(PG_GETARG_TEXT_PP(0));
    Oid oid = LookupRegType(name, &typmod);

    pfree_ext(name);
    if (!OidIsValid(oid)) {
        PG_RETURN_NULL();
    }
    PG_RETURN_INT32(typmod);
}

/*
 * FuncnameGetCandidates also considers constructors and member methods of
 * other types. For a qualified probe, check the owner before counting matches.
 * pg_proc stores the type OID in propackageid for non-package methods.
 */
static bool RegRoutineMatchesQualifier(FuncCandidateList candidate, const ObjectAddress& qualifier)
{
    if (!OidIsValid(qualifier.objectId)) {
        return true;
    }
    if (qualifier.classId == PackageRelationId) {
        return candidate->packageOid == qualifier.objectId;
    }
    if (OidIsValid(candidate->packageOid)) {
        return false;
    }
    HeapTuple tuple = SearchSysCache1(PROCOID, ObjectIdGetDatum(candidate->oid));
    if (!HeapTupleIsValid(tuple)) {
        return false;
    }
    bool isNull = false;
    Datum typeId = SysCacheGetAttr(PROCOID, tuple, Anum_pg_proc_packageid, &isNull);
    ReleaseSysCache(tuple);
    return !isNull && DatumGetObjectId(typeId) == qualifier.objectId;
}

/* to_regproc - a name without argument types must identify one visible function. */
Datum to_regproc(PG_FUNCTION_ARGS)
{
    char* name = text_to_cstring(PG_GETARG_TEXT_PP(0));
    Oid result = InvalidOid;
    bool overflow = false;

    bool numeric = ParseDashOrOid(name, &result, &overflow);
    if (!numeric) {
        List* names = RegNameList(name);
        ObjectAddress qualifier = InvalidObjectAddress;
        if (!RegNameCanResolve(names, OBJECT_FUNCTION, &qualifier)) {
            pfree_ext(name);
            PG_RETURN_NULL();
        }
        FuncCandidateList candidate = FuncnameGetCandidates(names, -1, NIL, false, false, false);
        for (; candidate != NULL; candidate = candidate->next) {
            if (!RegRoutineMatchesQualifier(candidate, qualifier)) {
                continue;
            }
            if (OidIsValid(result)) {
                result = InvalidOid; /* More than one visible overload. */
                break;
            }
            result = candidate->oid;
        }
    }
    pfree_ext(name);
    if (overflow || (!numeric && !OidIsValid(result))) {
        PG_RETURN_NULL();
    }
    PG_RETURN_OID(result);
}

/*
 * to_regprocedure - resolve a function signature like regprocedurein.
 * Compare declared argument OIDs exactly, including client-encrypted types.
 */
Datum to_regprocedure(PG_FUNCTION_ARGS)
{
    char* name = text_to_cstring(PG_GETARG_TEXT_PP(0));
    Oid result = InvalidOid;
    bool overflow = false;

    bool numeric = ParseDashOrOid(name, &result, &overflow);
    if (!numeric) {
        int nargs = 0;
        Oid argtypes[FUNC_MAX_ARGS];
        List* names = ParseRegSignature(name, false, &nargs, argtypes);
        ObjectAddress qualifier = InvalidObjectAddress;
        if (!RegNameCanResolve(names, OBJECT_FUNCTION, &qualifier)) {
            pfree_ext(name);
            PG_RETURN_NULL();
        }
        FuncCandidateList candidate = FuncnameGetCandidates(names, nargs, NIL, false, false, false);
        for (; candidate != NULL; candidate = candidate->next) {
            if (memcmp(candidate->args, argtypes, nargs * sizeof(Oid)) == 0 &&
                RegRoutineMatchesQualifier(candidate, qualifier)) {
                result = candidate->oid;
                break;
            }
        }
    }
    pfree_ext(name);
    if (overflow || (!numeric && !OidIsValid(result))) {
        PG_RETURN_NULL();
    }
    PG_RETURN_OID(result);
}

/*
 * to_regoper - an operator name must identify one visible candidate across
 * all arities. A dash is an operator name, so only digits denote an OID.
 */
Datum to_regoper(PG_FUNCTION_ARGS)
{
    char* name = text_to_cstring(PG_GETARG_TEXT_PP(0));
    Oid result = InvalidOid;
    bool overflow = false;

    bool numeric = ParseNumericOid(name, &result, &overflow);
    if (!numeric) {
        List* names = RegNameList(name);
        if (RegNameCanResolve(names, OBJECT_OPERATOR)) {
            FuncCandidateList matches = OpernameGetCandidates(names, '\0');
            if (matches != NULL && matches->next == NULL) {
                result = matches->oid;
            }
        }
    }
    pfree_ext(name);
    if (overflow || (!numeric && !OidIsValid(result))) {
        PG_RETURN_NULL();
    }
    PG_RETURN_OID(result);
}

/*
 * to_regoperator - resolve an operator signature like regoperatorin. A unary
 * operator also requires two slots, with NONE for the missing operand.
 */
Datum to_regoperator(PG_FUNCTION_ARGS)
{
    char* name = text_to_cstring(PG_GETARG_TEXT_PP(0));
    Oid result = InvalidOid;
    bool overflow = false;

    bool numeric = ParseNumericOid(name, &result, &overflow);
    if (!numeric) {
        int nargs = 0;
        /* An operator always has 2 operand slots, including NONE for a unary operator. */
        Oid argtypes[2];
        List* names = ParseRegSignature(name, true, &nargs, argtypes);
        /* Require exactly 2 slots before looking up either operand. */
        if (nargs == 2 && RegNameCanResolve(names, OBJECT_OPERATOR)) {
            result = OpernameGetOprid(names, argtypes[0], argtypes[1]);
        }
    }
    pfree_ext(name);
    if (overflow || (!numeric && !OidIsValid(result))) {
        PG_RETURN_NULL();
    }
    PG_RETURN_OID(result);
}

/*
 * openGauss has no regdatabase, regnamespace, regrole or regcollation
 * alias types. Use the same OID syntax but return oid for these probes.
 * An explicit zero or '-' is a result. InvalidOid from a name lookup
 * indicates a missing object and must become SQL NULL.
 */
/* to_regdatabase - resolve a single database name. */
Datum to_regdatabase(PG_FUNCTION_ARGS)
{
    char* dbName = text_to_cstring(PG_GETARG_TEXT_PP(0));
    Oid result = InvalidOid;
    bool overflow = false;

    bool numeric = ParseDashOrOid(dbName, &result, &overflow);
    if (!numeric) {
        List* names = RegNameList(dbName);
        if (list_length(names) == 1) {
            result = get_database_oid(strVal(linitial(names)), true);
        }
    }
    pfree_ext(dbName);
    if (overflow || (!numeric && !OidIsValid(result))) {
        PG_RETURN_NULL();
    }
    PG_RETURN_OID(result);
}

/* to_regnamespace - look up the catalog name without expanding the pg_temp relation alias. */
Datum to_regnamespace(PG_FUNCTION_ARGS)
{
    char* schemaName = text_to_cstring(PG_GETARG_TEXT_PP(0));
    Oid result = InvalidOid;
    bool overflow = false;

    bool numeric = ParseDashOrOid(schemaName, &result, &overflow);
    if (!numeric) {
        List* names = RegNameList(schemaName);
        if (list_length(names) == 1) {
            result = get_namespace_oid(strVal(linitial(names)), true);
        }
    }
    pfree_ext(schemaName);
    if (overflow || (!numeric && !OidIsValid(result))) {
        PG_RETURN_NULL();
    }
    PG_RETURN_OID(result);
}

/* to_regrole - resolve a role name visible to the current user. */
Datum to_regrole(PG_FUNCTION_ARGS)
{
    char* roleName = text_to_cstring(PG_GETARG_TEXT_PP(0));
    Oid result = InvalidOid;
    bool overflow = false;

    bool numeric = ParseDashOrOid(roleName, &result, &overflow);
    if (!numeric) {
        List* names = RegNameList(roleName);
        if (list_length(names) == 1) {
            result = get_role_oid(strVal(linitial(names)), true);
            /*
             * Match pg_roles: only SYSADMIN and CREATEROLE can see other
             * roles. Use the effective role after SET ROLE. Numeric OIDs
             * are parsed above without checking whether a role exists.
             */
            Oid userId = GetUserId();
            if (result != userId && !systemDBA_arg(userId) && !isSecurityadmin(userId)) {
                result = InvalidOid;
            }
        }
    }
    pfree_ext(roleName);
    if (overflow || (!numeric && !OidIsValid(result))) {
        PG_RETURN_NULL();
    }
    PG_RETURN_OID(result);
}

/* to_regcollation - resolve a collation in the specified schema or search path. */
Datum to_regcollation(PG_FUNCTION_ARGS)
{
    char* collName = text_to_cstring(PG_GETARG_TEXT_PP(0));
    Oid result = InvalidOid;
    bool overflow = false;

    bool numeric = ParseDashOrOid(collName, &result, &overflow);
    if (!numeric) {
        List* names = RegNameList(collName, true);
        if (!RegNameCanResolve(names, OBJECT_COLLATION)) {
            pfree_ext(collName);
            PG_RETURN_NULL();
        }
        result = get_collation_oid(names, true);
        if (!OidIsValid(result) && u_sess->attr.attr_sql.enable_ignore_case_in_dquotes) {
            FoldRegIdentifier(strVal(llast(names)));
            result = get_collation_oid(names, true);
        }
        /*
         * B-format SQL can fall back to a database-wide collation search.
         * A qualified probe must not report a match from a different schema.
         */
        if (DB_IS_CMPT(B_FORMAT) && OidIsValid(result) && list_length(names) > 1) {
            /* The schema is 2 positions from the end of the qualified name. */
            const char* schema = strVal(list_nth(names, list_length(names) - 2));
            HeapTuple tuple = SearchSysCache1(COLLOID, ObjectIdGetDatum(result));
            if (!HeapTupleIsValid(tuple)) {
                pfree_ext(collName);
                PG_RETURN_NULL();
            }
            Oid nspid = ((Form_pg_collation)GETSTRUCT(tuple))->collnamespace;
            ReleaseSysCache(tuple);
            if (nspid != LookupNamespaceNoError(schema)) {
                pfree_ext(collName);
                PG_RETURN_NULL();
            }
        }
    }
    pfree_ext(collName);
    if (overflow || (!numeric && !OidIsValid(result))) {
        PG_RETURN_NULL();
    }
    PG_RETURN_OID(result);
}
