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

/*-------------------------------------------------------------------------
 *
 * trgm_regexp.c
 *	  Regular expression matching using trigrams.
 *
 * The general idea of trigram index support for a regular expression (regex)
 * search is to transform the regex into a logical expression on trigrams.
 * For example:
 *
 *	 (ab|cd)efg  =>  ((abe & bef) | (cde & def)) & efg
 *
 * If a string matches the regex, then it must match the logical expression on
 * trigrams.  The opposite is not necessarily true, however: a string that
 * matches the logical expression might not match the original regex.  Such
 * false positives are removed via recheck, by running the regular regex match
 * operator on the retrieved heap tuple.
 *
 * Since the trigram expression involves both AND and OR operators, we can't
 * expect the core index machinery to evaluate it completely.  Instead, the
 * result of regex analysis is a list of trigrams to be sought in the index,
 * plus a simplified graph that is used by trigramsMatchGraph() to determine
 * whether a particular indexed value matches the expression.
 *
 * Converting a regex to a trigram expression is based on analysis of an
 * automaton corresponding to the regex.  The algorithm consists of four
 * stages:
 *
 * 1) Compile the regexp to NFA form.  This is handled by the PostgreSQL
 *	  regexp library, which provides accessors for its opaque regex_t struct
 *	  to expose the NFA state graph and the "colors" (sets of equivalent
 *	  characters) used as state transition labels.
 *
 * 2) Transform the original NFA into an expanded graph, where arcs
 *	  are labeled with trigrams that must be present in order to move from
 *	  one state to another via the arcs.  The trigrams used in this stage
 *	  consist of colors, not characters, as in the original NFA.
 *
 * 3) Expand the color trigrams into regular trigrams consisting of
 *	  characters.  If too many distinct trigrams are produced, trigrams are
 *	  eliminated and the graph is simplified until it's simple enough.
 *
 * 4) Finally, the resulting graph is packed into a TrgmPackedGraph struct,
 *	  and returned to the caller.
 *
 * 1) Compile the regexp to NFA form
 * ---------------------------------
 * The automaton returned by the regexp compiler is a graph where vertices
 * are "states" and arcs are labeled with colors.  Each color represents
 * a set of characters, so that all characters assigned to the same color
 * are interchangeable, so far as matching the regexp is concerned.  There
 * are two special states: "initial" and "final".  A state can have multiple
 * outgoing arcs labeled with the same color, which makes the automaton
 * non-deterministic, because it can be in many states simultaneously.
 *
 * Note that this NFA is already lossy compared to the original regexp,
 * since it ignores some regex features such as lookahead constraints and
 * backref matching.  This is OK for our purposes since it's still the case
 * that only strings matching the NFA can possibly satisfy the regexp.
 *
 * 2) Transform the original NFA into an expanded graph
 * ----------------------------------------------------
 * In the 2nd stage, the automaton is transformed into a graph based on the
 * original NFA.  Each state in the expanded graph represents a state from
 * the original NFA, plus a prefix identifying the last two characters
 * (colors, to be precise) seen before entering the state.  There can be
 * multiple states in the expanded graph for each state in the original NFA,
 * depending on what characters can precede it.  A prefix position can be
 * "unknown" if it's uncertain what the preceding character was, or "blank"
 * if the character was a non-word character (we don't need to distinguish
 * which non-word character it was, so just think of all of them as blanks).
 *
 * For convenience in description, call an expanded-state identifier
 * (two prefix colors plus a state number from the original NFA) an
 * "enter key".
 *
 * Each arc of the expanded graph is labeled with a trigram that must be
 * present in the string to match.  We can construct this from an out-arc of
 * the underlying NFA state by combining the expanded state's prefix with the
 * color label of the underlying out-arc, if neither prefix position is
 * "unknown".  But note that some of the colors in the trigram might be
 * "blank".  This is OK since we want to generate word-boundary trigrams as
 * the regular trigram machinery would, if we know that some word characters
 * must be adjacent to a word boundary in all strings matching the NFA.
 *
 * The expanded graph can also have fewer states than the original NFA,
 * because we don't bother to make a separate state entry unless the state
 * is reachable by a valid arc.  When an enter key is reachable from a state
 * of the expanded graph, but we do not know a complete trigram associated
 * with that transition, we cannot make a valid arc; instead we insert the
 * enter key into the enterKeys list of the source state.  This effectively
 * means that the two expanded states are not reliably distinguishable based
 * on examining trigrams.
 *
 * So the expanded graph resembles the original NFA, but the arcs are
 * labeled with trigrams instead of individual characters, and there may be
 * more or fewer states.  It is a lossy representation of the original NFA:
 * any string that matches the original regexp must match the expanded graph,
 * but the reverse is not true.
 *
 * We build the expanded graph through a breadth-first traversal of states
 * reachable from the initial state.  At each reachable state, we identify the
 * states reachable from it without traversing a predictable trigram, and add
 * those states' enter keys to the current state.  Then we generate all
 * out-arcs leading out of this collection of states that have predictable
 * trigrams, adding their target states to the queue of states to examine.
 *
 * When building the graph, if the number of states or arcs exceed pre-defined
 * limits, we give up and simply mark any states not yet processed as final
 * states.  Roughly speaking, that means that we make use of some portion from
 * the beginning of the regexp.  Also, any colors that have too many member
 * characters are treated as "unknown", so that we can't derive trigrams
 * from them.
 *
 * 3) Expand the color trigrams into regular trigrams
 * --------------------------------------------------
 * The trigrams in the expanded graph are "color trigrams", consisting
 * of three consecutive colors that must be present in the string. But for
 * search, we need regular trigrams consisting of characters. In the 3rd
 * stage, the color trigrams are expanded into regular trigrams. Since each
 * color can represent many characters, the total number of regular trigrams
 * after expansion could be very large. Because searching the index for
 * thousands of trigrams would be slow, and would likely produce so many
 * false positives that we would have to traverse a large fraction of the
 * index, the graph is simplified further in a lossy fashion by removing
 * color trigrams. When a color trigram is removed, the states connected by
 * any arcs labeled with that trigram are merged.
 *
 * Trigrams do not all have equivalent value for searching: some of them are
 * more frequent and some of them are less frequent. Ideally, we would like
 * to know the distribution of trigrams, but we don't. But because of padding
 * we know for sure that the empty character is more frequent than others,
 * so we can penalize trigrams according to presence of whitespace. The
 * penalty assigned to each color trigram is the number of simple trigrams
 * it would produce, times the penalties[] multiplier associated with its
 * whitespace content. (The penalties[] constants were calculated by analysis
 * of some real-life text.) We eliminate color trigrams starting with the
 * highest-penalty one, until we get to a total penalty of no more than
 * WISH_TRGM_PENALTY. However, we cannot remove a color trigram if that would
 * lead to merging the initial and final states, so we may not be able to
 * reach WISH_TRGM_PENALTY. It's still okay so long as we have no more than
 * MAX_TRGM_COUNT simple trigrams in total, otherwise we fail.
 *
 * 4) Pack the graph into a compact representation
 * -----------------------------------------------
 * The 2nd and 3rd stages might have eliminated or merged many of the states
 * and trigrams created earlier, so in this final stage, the graph is
 * compacted and packed into a simpler struct that contains only the
 * information needed to evaluate it.
 *
 * ALGORITHM EXAMPLE:
 *
 * Consider the example regex "ab[cd]".  This regex is transformed into the
 * following NFA (for simplicity we show colors as their single members):
 *
 *					  4#
 *					c/
 *		 a	   b	/
 *	 1* --- 2 ---- 3
 *					\
 *					d\
 *					  5#
 *
 * We use * to mark initial state and # to mark final state. It's not depicted,
 * but states 1, 4, 5 have self-referencing arcs for all possible characters,
 * because this pattern can match to any part of a string.
 *
 * As the result of stage 2 we will have the following graph:
 *
 *		  abc	 abd
 *	 2# <---- 1* ----> 3#
 *
 * The process for generating this graph is:
 * 1) Create state 1 with enter key (UNKNOWN, UNKNOWN, 1).
 * 2) Add key (UNKNOWN, "a", 2) to state 1.
 * 3) Add key ("a", "b", 3) to state 1.
 * 4) Create new state 2 with enter key ("b", "c", 4).  Add an arc
 *	  from state 1 to state 2 with label trigram "abc".
 * 5) Mark state 2 final because state 4 of source NFA is marked as final.
 * 6) Create new state 3 with enter key ("b", "d", 5).  Add an arc
 *	  from state 1 to state 3 with label trigram "abd".
 * 7) Mark state 3 final because state 5 of source NFA is marked as final.
 *
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *	  contrib/pg_trgm/trgm_regexp.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "knl/knl_variable.h"
#include "trgm_opengauss.h"

#include "trgm_regexport.h"
#include "trgm.h"
#include "tsearch/ts_locale.h"
#include "utils/hsearch.h"
#include "utils/memutils.h"

static const int INITIAL_TRIGRAM_NFA_STATES = 1024;
static const int MINIMUM_MERGE_ARCS = 2;
static const int WHITESPACE_ENCODING_RADIX = 2;

/*
 * Uncomment (or use -DTRGM_REGEXP_DEBUG) to print debug info,
 * for exploring and debugging the algorithm implementation.
 * This produces three graph files in /tmp, in Graphviz .gv format.
 * Some progress information is also printed to postmaster stderr.
 */

/*
 * These parameters are used to limit the amount of work done.
 * Otherwise regex processing could be too slow and memory-consuming.
 *
 *	MAX_EXPANDED_STATES - How many states we allow in expanded graph
 *	MAX_EXPANDED_ARCS - How many arcs we allow in expanded graph
 *	MAX_TRGM_COUNT - How many simple trigrams we allow to be extracted
 *	WISH_TRGM_PENALTY - Maximum desired sum of color trigram penalties
 *	COLOR_COUNT_LIMIT - Maximum number of characters per color
 */
#define MAX_EXPANDED_STATES 128
#define MAX_EXPANDED_ARCS 1024
#define MAX_TRGM_COUNT 256
#define WISH_TRGM_PENALTY 16
#define COLOR_COUNT_LIMIT 256

/*
 * Penalty multipliers for trigram counts depending on whitespace contents.
 * Numbers based on analysis of real-life texts.
 */
static const float4 penalties[8] = {
    1.0f,  /* "aaa" */
    3.5f,  /* "aa " */
    0.0f,  /* "a a" (impossible) */
    0.0f,  /* "a  " (impossible) */
    4.2f,  /* " aa" */
    2.1f,  /* " a " */
    25.0f, /* "  a" */
    0.0f   /* "   " (impossible) */
};

/* Struct representing a single pg_wchar, converted back to multibyte form */
typedef struct {
    char bytes[MAX_MULTIBYTE_CHAR_LEN];
} TrgmMbChar;

/*
 * Attributes of NFA colors:
 *
 *	expandable				- we know the character expansion of this color
 *	containsNonWord			- color contains non-word characters
 *							  (which will not be extracted into trigrams)
 *	wordCharsCount			- count of word characters in color
 *	wordChars				- array of this color's word characters
 *							  (which can be extracted into trigrams)
 *
 * When expandable is false, the other attributes don't matter; we just
 * assume this color represents unknown character(s).
 */
typedef struct {
    bool expandable;
    bool containsNonWord;
    int wordCharsCount;
    TrgmMbChar* wordChars;
} TrgmColorInfo;

/*
 * A "prefix" is information about the colors of the last two characters read
 * before reaching a specific NFA state.  These colors can have special values
 * COLOR_UNKNOWN and COLOR_BLANK.  COLOR_UNKNOWN means that we have no
 * information, for example because we read some character of an unexpandable
 * color.  COLOR_BLANK means that we read a non-word character.
 *
 * We call a prefix ambiguous if at least one of its colors is unknown.  It's
 * fully ambiguous if both are unknown, partially ambiguous if only the first
 * is unknown.  (The case of first color known, second unknown is not valid.)
 *
 * Wholly- or partly-blank prefixes are mostly handled the same as regular
 * color prefixes.  This allows us to generate appropriate partly-blank
 * trigrams when the NFA requires word character(s) to appear adjacent to
 * non-word character(s).
 */

/* We assume that colors returned by the regexp engine cannot be these: */
#define COLOR_UNKNOWN (-3)
#define COLOR_BLANK (-4)

typedef struct {
    int colors[LAST_TRIGRAM_CHARACTER];
} TrgmPrefix;

/*
 * Color-trigram data type.  Note that some elements of the trigram can be
 * COLOR_BLANK, but we don't allow COLOR_UNKNOWN.
 */
typedef struct {
    int colors[3];
} ColorTrgm;

/*
 * Key identifying a state of our expanded graph: color prefix, and number
 * of the corresponding state in the underlying regex NFA.  The color prefix
 * shows how we reached the regex state (to the extent that we know it).
 */
typedef struct {
    TrgmPrefix prefix;
    int nstate;
} TrgmStateKey;

/*
 * One state of the expanded graph.
 *
 *	stateKey - ID of this state
 *	arcs	 - outgoing arcs of this state (List of TrgmArc)
 *	enterKeys - enter keys reachable from this state without reading any
 *			   predictable trigram (List of TrgmStateKey)
 *	flags	 - flag bits
 *	snumber  - number of this state (initially assigned as -1, -2, etc,
 *			   for debugging purposes only; then at the packaging stage,
 *			   surviving states are renumbered with positive numbers)
 *	parent	 - parent state, if this state has been merged into another
 *	tentFlags - flags this state would acquire via planned merges
 *	tentParent - planned parent state, if considering a merge
 */
#define TSTATE_INIT 0x01 /* flag indicating this state is initial */
#define TSTATE_FIN 0x02  /* flag indicating this state is final */

typedef struct TrgmState {
    TrgmStateKey stateKey; /* hashtable key: must be first field */
    List* arcs;
    List* enterKeys;
    int flags;
    int snumber;
    struct TrgmState* parent;
    int tentFlags;
    struct TrgmState* tentParent;
} TrgmState;

/*
 * One arc in the expanded graph.
 */
typedef struct {
    ColorTrgm ctrgm;   /* trigram needed to traverse arc */
    TrgmState* target; /* next state */
} TrgmArc;

/*
 * Information about arc of specific color trigram (used in stage 3)
 *
 * Contains pointers to the source and target states.
 */
typedef struct {
    TrgmState* source;
    TrgmState* target;
} TrgmArcInfo;

/*
 * Information about color trigram (used in stage 3)
 *
 * ctrgm	- trigram itself
 * cnumber	- number of this trigram (used in the packaging stage)
 * count	- number of simple trigrams created from this color trigram
 * expanded - indicates this color trigram is expanded into simple trigrams
 * arcs		- list of all arcs labeled with this color trigram.
 */
typedef struct {
    ColorTrgm ctrgm;
    int cnumber;
    int count;
    float4 penalty;
    bool expanded;
    List* arcs;
} ColorTrgmInfo;

/*
 * Data structure representing all the data we need during regex processing.
 *
 *	regex			- compiled regex
 *	colorInfo		- extracted information about regex's colors
 *	ncolors			- number of colors in colorInfo[]
 *	states			- hashtable of TrgmStates (states of expanded graph)
 *	initState		- pointer to initial state of expanded graph
 *	queue			- queue of to-be-processed TrgmStates
 *	keysQueue		- queue of to-be-processed TrgmStateKeys
 *	arcsCount		- total number of arcs of expanded graph (for resource
 *					  limiting)
 *	overflowed		- we have exceeded resource limit for transformation
 *	colorTrgms		- array of all color trigrams present in graph
 *	colorTrgmsCount - count of those color trigrams
 *	totalTrgmCount	- total count of extracted simple trigrams
 */
typedef struct {
    /* Source regexp, and color information extracted from it (stage 1) */
    regex_t* regex;
    TrgmColorInfo* colorInfo;
    int ncolors;

    /* Expanded graph (stage 2) */
    HTAB* states;
    TrgmState* initState;
    int nstates;

    /* Workspace for stage 2 */
    List* queue;
    List* keysQueue;
    int arcsCount;
    bool overflowed;

    /* Information about distinct color trigrams in the graph (stage 3) */
    ColorTrgmInfo* colorTrgms;
    int colorTrgmsCount;
    int totalTrgmCount;
} TrgmNFA;

/*
 * Final, compact representation of expanded graph.
 */
typedef struct {
    int targetState; /* index of target state (zero-based) */
    int colorTrgm;   /* index of color trigram for transition */
} TrgmPackedArc;

typedef struct {
    int arcsCount;       /* number of out-arcs for this state */
    TrgmPackedArc* arcs; /* array of arcsCount packed arcs */
} TrgmPackedState;

/* "typedef struct TrgmPackedGraph TrgmPackedGraph" appears in trgm.h */
struct TrgmPackedGraph {
    /*
     * colorTrigramsCount and colorTrigramGroups contain information about how
     * trigrams are grouped into color trigrams.  "colorTrigramsCount" is the
     * count of color trigrams and "colorTrigramGroups" contains number of
     * simple trigrams for each color trigram.  The array of simple trigrams
     * (stored separately from this struct) is ordered so that the simple
     * trigrams for each color trigram are consecutive, and they're in order
     * by color trigram number.
     */
    int colorTrigramsCount;
    int* colorTrigramGroups; /* array of size colorTrigramsCount */

    /*
     * The states of the simplified NFA.  State number 0 is always initial
     * state and state number 1 is always final state.
     */
    int statesCount;
    TrgmPackedState* states; /* array of size statesCount */

    /* Temporary work space for trigramsMatchGraph() */
    bool* colorTrigramsActive; /* array of size colorTrigramsCount */
    bool* statesActive;        /* array of size statesCount */
    int* statesQueue;          /* array of size statesCount */
};

/*
 * Temporary structure for representing an arc during packaging.
 */
typedef struct {
    int sourceState;
    int targetState;
    int colorTrgm;
} TrgmPackArcInfo;

/* prototypes for private functions */
static TRGM* createTrgmNFAInternal(regex_t* regex, TrgmPackedGraph** graph, MemoryContext rcontext);
static void RE_compile(regex_t* regex, text* text_re, int cflags, Oid collation);
static void getColorInfo(regex_t* regex, TrgmNFA* trgmNFA);
static bool convertPgWchar(pg_wchar c, TrgmMbChar* result);
static void TransformGraph(TrgmNFA* trgmNFA);
static void ProcessState(TrgmNFA* trgmNFA, TrgmState* state);
static void AddKey(TrgmNFA* trgmNFA, TrgmState* state, TrgmStateKey* key);
static void AddKeyToQueue(TrgmNFA* trgmNFA, TrgmStateKey* key);
static void AddArcs(TrgmNFA* trgmNFA, TrgmState* state);
static void AddArc(TrgmNFA* trgmNFA, TrgmState* state, TrgmStateKey* key, int co, TrgmStateKey* destKey);
static bool ValidArcLabel(TrgmStateKey* key, int co);
static TrgmState* GetState(TrgmNFA* trgmNFA, TrgmStateKey* key);
static bool PrefixContains(TrgmPrefix* prefix1, TrgmPrefix* prefix2);
static bool SelectColorTrigrams(TrgmNFA* trgmNFA);
static TRGM* expandColorTrigrams(TrgmNFA* trgmNFA, MemoryContext rcontext);
static void FillTrgm(trgm* ptrgm, TrgmMbChar s[3]);
static void MergeStates(TrgmState* state1, TrgmState* state2);
static int ColorTrgmInfoCmp(const void* p1, const void* p2);
static int ColorTrgmInfoPenaltyCmp(const void* p1, const void* p2);
static TrgmPackedGraph* packGraph(TrgmNFA* trgmNFA, MemoryContext rcontext);
static int PackArcInfoCmp(const void* a1, const void* a2);

#ifdef TRGM_REGEXP_DEBUG
static void WriteDebugGraph(const char* path, const StringInfoData* buffer)
{
    FILE* file = fopen(path, "w");
    if (file == NULL) {
        ereport(ERROR, (errcode_for_file_access(), errmsg("could not open file \"%s\": %m", path)));
    }
    int written = fprintf(file, "%s", buffer->data);
    int writeErrno = errno;
    int closed = fclose(file);
    if (written < 0) {
        errno = writeErrno;
    }
    if (written < 0 || closed != 0) {
        ereport(ERROR, (errcode_for_file_access(), errmsg("could not write file \"%s\": %m", path)));
    }
}

static void printSourceNFA(regex_t* regex, TrgmColorInfo* colors, int ncolors);
static void printTrgmNFA(TrgmNFA* trgmNFA);
static void printTrgmColor(StringInfo buf, int co);
static void printTrgmPackedGraph(TrgmPackedGraph* packedGraph, TRGM* trigrams);
#endif

/*
 * Main entry point to process a regular expression.
 *
 * Returns an array of trigrams required by the regular expression, or NULL if
 * the regular expression was too complex to analyze.  In addition, a packed
 * graph representation of the regex is returned into *graph.  The results
 * must be allocated in rcontext (which might or might not be the current
 * context).
 */
TRGM* createTrgmNFA(text* text_re, Oid collation, TrgmPackedGraph** graph, MemoryContext rcontext)
{
    TRGM* trg;
    regex_t regex;
    MemoryContext tmpcontext;
    MemoryContext oldcontext;

    /*
     * This processing generates a great deal of cruft, which we'd like to
     * clean up before returning (since this function may be called in a
     * query-lifespan memory context).  Make a temp context we can work in so
     * that cleanup is easy.
     */
    tmpcontext = AllocSetContextCreate(CurrentMemoryContext, "createTrgmNFA temporary context", ALLOCSET_DEFAULT_SIZES);
    oldcontext = MemoryContextSwitchTo(tmpcontext);

    /*
     * Stage 1: Compile the regexp into a NFA, using the regexp library.
     * Do not pass REG_NOSUB: the native engine otherwise discards capturing
     * groups and rejects valid backreferences.
     */
#ifdef IGNORECASE
    RE_compile(&regex, text_re, REG_ADVANCED | REG_ICASE, collation);
#else
    RE_compile(&regex, text_re, REG_ADVANCED, collation);
#endif

    trg = createTrgmNFAInternal(&regex, graph, rcontext);

    /* Clean up all the cruft we created (including regex) */
    MemoryContextSwitchTo(oldcontext);
    MemoryContextDelete(tmpcontext);

    return trg;
}

/*
 * Body of createTrgmNFA, exclusive of regex compilation/freeing.
 */
static TRGM* createTrgmNFAInternal(regex_t* regex, TrgmPackedGraph** graph, MemoryContext rcontext)
{
    TRGM* trg;
    TrgmNFA trgmNFA;

    trgmNFA.regex = regex;

    /* Collect color information from the regex */
    getColorInfo(regex, &trgmNFA);

#ifdef TRGM_REGEXP_DEBUG
    printSourceNFA(regex, trgmNFA.colorInfo, trgmNFA.ncolors);
#endif

    /*
     * Stage 2: Create an expanded graph from the source NFA.
     */
    TransformGraph(&trgmNFA);

#ifdef TRGM_REGEXP_DEBUG
    printTrgmNFA(&trgmNFA);
#endif

    /*
     * Fail if we were unable to make a nontrivial graph, ie it is possible to
     * get from the initial state to the final state without reading any
     * predictable trigram.
     */
    if (trgmNFA.initState->flags & TSTATE_FIN) {
        return NULL;
    }

    /*
     * Stage 3: Select color trigrams to expand.  Fail if too many trigrams.
     */
    if (!SelectColorTrigrams(&trgmNFA)) {
        return NULL;
    }

    /*
     * Stage 4: Expand color trigrams and pack graph into final
     * representation.
     */
    trg = expandColorTrigrams(&trgmNFA, rcontext);

    *graph = packGraph(&trgmNFA, rcontext);

#ifdef TRGM_REGEXP_DEBUG
    printTrgmPackedGraph(*graph, trg);
#endif

    return trg;
}

/*
 * Main entry point for evaluating a graph during index scanning.
 *
 * The check[] array is indexed by trigram number (in the array of simple
 * trigrams returned by createTrgmNFA), and holds true for those trigrams
 * that are present in the index entry being checked.
 */
static bool ActivateTrigramState(TrgmPackedGraph* graph, TrgmPackedState* state, int& queueOut)
{
    int cnt = state->arcsCount;
    int i;
    /* Loop over state's out-arcs */
    for (i = 0; i < cnt; i++) {
        TrgmPackedArc* arc = &state->arcs[i];

        /*
         * If corresponding color trigram is present then activate the
         * corresponding state.  We're done if that's the final state,
         * otherwise queue the state if it's not been queued already.
         */
        if (graph->colorTrigramsActive[arc->colorTrgm]) {
            int nextstate = arc->targetState;

            if (nextstate == 1) {
                return true;
            } /* success: final state is reachable */

            if (!graph->statesActive[nextstate]) {
                graph->statesActive[nextstate] = true;
                graph->statesQueue[queueOut++] = nextstate;
            }
        }
    }
    return false;
}

bool TrigramsMatchGraph(TrgmPackedGraph* graph, bool* check)
{
    int i;
    int j;
    int k;
    int queueIn;
    int queueOut;

    /*
     * Reset temporary working areas.
     */
    TrgmSetMemory(graph->colorTrigramsActive, 0, sizeof(bool) * graph->colorTrigramsCount);
    TrgmSetMemory(graph->statesActive, 0, sizeof(bool) * graph->statesCount);

    /*
     * Check which color trigrams were matched.  A match for any simple
     * trigram associated with a color trigram counts as a match of the color
     * trigram.
     */
    j = 0;
    for (i = 0; i < graph->colorTrigramsCount; i++) {
        int cnt = graph->colorTrigramGroups[i];

        for (k = j; k < j + cnt; k++) {
            if (check[k]) {
                /*
                 * Found one matched trigram in the group. Can skip the rest
                 * of them and go to the next group.
                 */
                graph->colorTrigramsActive[i] = true;
                break;
            }
        }
        j = j + cnt;
    }

    /*
     * Initialize the statesQueue to hold just the initial state.  Note:
     * statesQueue has room for statesCount entries, which is certainly enough
     * since no state will be put in the queue more than once. The
     * statesActive array marks which states have been queued.
     */
    graph->statesActive[0] = true;
    graph->statesQueue[0] = 0;
    queueIn = 0;
    queueOut = 1;

    /* Process queued states as long as there are any. */
    while (queueIn < queueOut) {
        int stateno = graph->statesQueue[queueIn++];
        TrgmPackedState* state = &graph->states[stateno];

        if (ActivateTrigramState(graph, state, queueOut)) {
            return true;
        }
    }

    /* Queue is empty, so match fails. */
    return false;
}

/*
 * Compile regex string into struct at *regex.
 * NB: pg_regfree must be applied to regex if this completes successfully.
 */
static void RE_compile(regex_t* regex, text* text_re, int cflags, Oid collation)
{
    int textReLen = VARSIZE_ANY_EXHDR(text_re);
    char* textReVal = VARDATA_ANY(text_re);
    pg_wchar* pattern;
    int patternLen;
    int regcompResult;
    char errMsg[100];

    /* Convert pattern string to wide characters */
    pattern = (pg_wchar*)palloc((textReLen + 1) * sizeof(pg_wchar));
    patternLen = pg_mb2wchar_with_len(textReVal, pattern, textReLen);

    /* Compile regex */
    regcompResult = pg_regcomp(regex, pattern, patternLen, cflags, collation);

    pfree(pattern);
    if (regcompResult != REG_OKAY) {
        /* re didn't compile (no need for pg_regfree, if so) */
        pg_regerror(regcompResult, regex, errMsg, sizeof(errMsg));
        ereport(ERROR, (errcode(ERRCODE_INVALID_REGULAR_EXPRESSION), errmsg("invalid regular expression: %s", errMsg)));
    }
}

/*---------------------
 * Subroutines for pre-processing the color map (stage 1).
 *---------------------
 */

/*
 * Fill TrgmColorInfo structure for each color using regex export functions.
 */
static void getColorInfo(regex_t* regex, TrgmNFA* trgmNFA)
{
    int colorsCount = trgm_reg_getnumcolors(regex);
    int i;

    trgmNFA->ncolors = colorsCount;
    trgmNFA->colorInfo = (TrgmColorInfo*)palloc0(colorsCount * sizeof(TrgmColorInfo));

    /*
     * Loop over colors, filling TrgmColorInfo about each.  Note we include
     * WHITE (0) even though we know it'll be reported as non-expandable.
     */
    for (i = 0; i < colorsCount; i++) {
        TrgmColorInfo* colorInfo = &trgmNFA->colorInfo[i];
        int charsCount = trgm_reg_getnumcharacters(regex, i);
        pg_wchar* chars;
        int j;

        if (charsCount < 0 || charsCount > COLOR_COUNT_LIMIT) {
            /* Non expandable, or too large to work with */
            colorInfo->expandable = false;
            continue;
        }

        colorInfo->expandable = true;
        colorInfo->containsNonWord = false;
        colorInfo->wordChars = (TrgmMbChar*)palloc(sizeof(TrgmMbChar) * charsCount);
        colorInfo->wordCharsCount = 0;

        /* Extract all the chars in this color */
        chars = (pg_wchar*)palloc(sizeof(pg_wchar) * charsCount);
        trgm_reg_getcharacters(regex, i, chars, charsCount);

        /*
         * Convert characters back to multibyte form, and save only those that
         * are word characters.  Set "containsNonWord" if any non-word
         * character.  (Note: it'd probably be nicer to keep the chars in
         * pg_wchar format for now, but IsWordCharacter wants to see multibyte.)
         */
        for (j = 0; j < charsCount; j++) {
            TrgmMbChar c;

            if (!convertPgWchar(chars[j], &c)) {
                continue;
            } /* ok to ignore it altogether */
            if (IsWordCharacter(c.bytes)) {
                colorInfo->wordChars[colorInfo->wordCharsCount++] = c;
            } else {
                colorInfo->containsNonWord = true;
            }
        }

        pfree(chars);
    }
}

/*
 * Convert pg_wchar to multibyte format.
 * Returns false if the character should be ignored completely.
 */
static bool convertPgWchar(pg_wchar c, TrgmMbChar* result)
{
    /* "s" has enough space for a multibyte character and a trailing NUL */
    char s[MAX_MULTIBYTE_CHAR_LEN + 1];

    /*
     * We can ignore the NUL character, since it can never appear in a PG text
     * string.  This avoids the need for various special cases when
     * reconstructing trigrams.
     */
    if (c == 0) {
        return false;
    }

    /* Do the conversion, making sure the result is NUL-terminated */
    TrgmSetMemory(s, 0, sizeof(s));
    pg_wchar2mb_with_len(&c, s, 1);

    /*
     * In IGNORECASE mode, we can ignore uppercase characters.  We assume that
     * the regex engine generated both uppercase and lowercase equivalents
     * within each color, since we used the REG_ICASE option; so there's no
     * need to process the uppercase version.
     *
     * XXX this code is dependent on the assumption that lowerstr() works the
     * same as the regex engine's internal case folding machinery.  Might be
     * wiser to expose pg_wc_tolower and test whether c == pg_wc_tolower(c).
     * On the other hand, the trigrams in the index were created using
     * lowerstr(), so we're probably screwed if there's any incompatibility
     * anyway.
     */
#ifdef IGNORECASE
    {
        char* lowerCased = lowerstr(s);
        if (strcmp(lowerCased, s) != 0) {
            pfree(lowerCased);
            return false;
        }
        pfree(lowerCased);
    }
#endif

    /* Fill result with exactly MAX_MULTIBYTE_CHAR_LEN bytes */
    TrgmCopyMemory(result->bytes, s, MAX_MULTIBYTE_CHAR_LEN);
    return true;
}

/*---------------------
 * Subroutines for expanding original NFA graph into a trigram graph (stage 2).
 *---------------------
 */

/*
 * Transform the graph, given a regex and extracted color information.
 *
 * We create and process a queue of expanded-graph states until all the states
 * are processed.
 *
 * This algorithm may be stopped due to resource limitation. In this case we
 * force every unprocessed branch to immediately finish with matching (this
 * can give us false positives but no false negatives) by marking all
 * unprocessed states as final.
 */
static void TransformGraph(TrgmNFA* trgmNFA)
{
    HASHCTL hashCtl;
    TrgmStateKey initkey;
    TrgmState* initstate;
    ListCell* lc;

    /* Initialize this stage's workspace in trgmNFA struct */
    trgmNFA->queue = NIL;
    trgmNFA->keysQueue = NIL;
    trgmNFA->arcsCount = 0;
    trgmNFA->overflowed = false;

    /* Create hashtable for states */
    hashCtl.keysize = sizeof(TrgmStateKey);
    hashCtl.entrysize = sizeof(TrgmState);
    hashCtl.hcxt = CurrentMemoryContext;
    trgmNFA->states =
        hash_create("Trigram NFA", INITIAL_TRIGRAM_NFA_STATES, &hashCtl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
    trgmNFA->nstates = 0;

    /* Create initial state: ambiguous prefix, NFA's initial state */
    MemSet(&initkey, 0, sizeof(initkey));
    initkey.prefix.colors[0] = COLOR_UNKNOWN;
    initkey.prefix.colors[1] = COLOR_UNKNOWN;
    initkey.nstate = trgm_reg_getinitialstate(trgmNFA->regex);

    initstate = GetState(trgmNFA, &initkey);
    initstate->flags |= TSTATE_INIT;
    trgmNFA->initState = initstate;

    /*
     * Recursively build the expanded graph by processing queue of states
     * (breadth-first search).  getState already put initstate in the queue.
     * Note that getState will append new states to the queue within the loop,
     * too; this works as long as we don't do repeat fetches using the "lc"
     * pointer.
     */
    foreach (lc, trgmNFA->queue) {
        TrgmState* state = (TrgmState*)lfirst(lc);

        /*
         * If we overflowed then just mark state as final.  Otherwise do
         * actual processing.
         */
        if (trgmNFA->overflowed) {
            state->flags |= TSTATE_FIN;
        } else {
            ProcessState(trgmNFA, state);
        }

        /* Did we overflow? */
        if (trgmNFA->arcsCount > MAX_EXPANDED_ARCS || hash_get_num_entries(trgmNFA->states) > MAX_EXPANDED_STATES) {
            trgmNFA->overflowed = true;
        }
    }
}

/*
 * Process one state: add enter keys and then add outgoing arcs.
 */
static void ProcessState(TrgmNFA* trgmNFA, TrgmState* state)
{
    ListCell* lc;

    /* keysQueue should be NIL already, but make sure */
    trgmNFA->keysQueue = NIL;

    /*
     * Add state's own key, and then process all keys added to keysQueue until
     * queue is finished.  But we can quit if the state gets marked final.
     */
    AddKey(trgmNFA, state, &state->stateKey);
    foreach (lc, trgmNFA->keysQueue) {
        TrgmStateKey* key = (TrgmStateKey*)lfirst(lc);
        if (state->flags & TSTATE_FIN) {
            break;
        }
        AddKey(trgmNFA, state, key);
    }

    /* Release keysQueue to clean up for next cycle */
    list_free(trgmNFA->keysQueue);
    trgmNFA->keysQueue = NIL;

    /*
     * Add outgoing arcs only if state isn't final (we have no interest in
     * outgoing arcs if we already match)
     */
    if (!(state->flags & TSTATE_FIN)) {
        AddArcs(trgmNFA, state);
    }
}

/*
 * Add the given enter key into the state's enterKeys list, and determine
 * whether this should result in any further enter keys being added.
 * If so, add those keys to keysQueue so that processState will handle them.
 *
 * If the enter key is for the NFA's final state, mark state as TSTATE_FIN.
 * This situation means that we can reach the final state from this expanded
 * state without reading any predictable trigram, so we must consider this
 * state as an accepting one.
 *
 * The given key could be a duplicate of one already in enterKeys, or be
 * redundant with some enterKeys.  So we check that before doing anything.
 *
 * Note that we don't generate any actual arcs here.  addArcs will do that
 * later, after we have identified all the enter keys for this state.
 */
static bool EnterKeyAlreadyCovered(TrgmState* state, TrgmStateKey* key)
{
    ListCell* cell;
    ListCell* previous = NULL;
    cell = list_head(state->enterKeys);
    while (cell != NULL) {
        ListCell* next = lnext(cell);
        bool removed = false;
        TrgmStateKey* existingKey = (TrgmStateKey*)lfirst(cell);
        if (existingKey->nstate == key->nstate) {
            if (PrefixContains(&existingKey->prefix, &key->prefix)) {
                /* This old key already covers the new key. Nothing to do */
                return true;
            }
            if (PrefixContains(&key->prefix, &existingKey->prefix)) {
                /*
                 * The new key covers this old key. Remove the old key, it's
                 * no longer needed once we add this key to the list.
                 */
                state->enterKeys = list_delete_cell(state->enterKeys, cell, previous);
                removed = true;
            }
        }
        if (!removed) {
            previous = cell;
        }
        cell = next;
    }

    return false;
}
