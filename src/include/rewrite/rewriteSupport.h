/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss-server is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

/* -------------------------------------------------------------------------
 *
 * rewriteSupport.h
 *
 *
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/rewrite/rewriteSupport.h
 *
 * -------------------------------------------------------------------------
 */
#ifndef REWRITESUPPORT_H
#define REWRITESUPPORT_H

/* The ON SELECT rule of a view is always named this: */
#define ViewSelectRuleName "_RETURN"

extern bool IsDefinedRewriteRule(Oid owningRel, const char* ruleName);

extern void SetRelationRuleStatus(Oid relationId, bool relHasRules, bool relIsBecomingView);

extern Oid get_rewrite_oid(Oid relid, const char* rulename, bool missing_ok);
extern Oid get_rewrite_oid_without_relid(const char* rulename, Oid* relid, bool missing_ok);
extern char* get_rewrite_rulename(Oid ruleid, bool missing_ok);
extern bool rel_has_rule(Oid relid, char ev_type);
extern Oid get_rewrite_relid(Oid ruleid, bool missing_ok);


#endif /* REWRITESUPPORT_H */
