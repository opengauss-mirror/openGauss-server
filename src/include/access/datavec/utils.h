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

#ifndef UTILS_H
#define UTILS_H
#include "postgres.h"
#include "fmgr/fmgr_comp.h"
#include "access/multi_redo_api.h"
#include <vector>

#define GENERIC_DEFAULT_ENABLE_PQ false
#define GENERIC_DEFAULT_USE_MMAP false
#define GENERIC_DEFAULT_USE_LSG false
#define GENERIC_DEFAULT_ENABLE_RABITQ false
#define GENERIC_DEFAULT_USE_FHT false
#define GENERIC_DEFAULT_REFINE_TYPE SQ8
#define GENERIC_DEFAULT_PQ_M 8
#define GENERIC_MIN_PQ_M 1
#define GENERIC_MAX_PQ_M HNSW_MAX_DIM
#define GENERIC_DEFAULT_PQ_KSUB 256
#define GENERIC_MIN_PQ_KSUB 1
#define GENERIC_MAX_PQ_KSUB 256
#define GENERIC_DEFAULT_LSG_DEGREE 96
#define GENERIC_MIN_LSG_DEGREE 32
#define GENERIC_MAX_LSG_DEGREE 128
#define GENERIC_DEFAULT_LSG_ALPHA 2.0
#define DIS_L2 1
#define DIS_IP 2
#define DIS_COSINE 3
#define L2_FUNC_OID 8431
#define IP_FUNC_OID 8434
#define HALF_L2_FUNC_OID 8644
#define HALF_IP_FUNC_OID 8493
#define SPARSE_L2_FUNC_OID 8470
#define SPARSE_IP_FUNC_OID 8463
#define SPARSE_L1_FUNC_OID 8467
#define BIT_JACCARD_FUNC_OID 8468
#define BIT_HAMMING_FUNC_OID 8469
#define CHUNK_STORAGE_SIZE (uint16)(6 * 1024)
#define LSGSAMPLE_STORAGE_SIZE (uint16)(6 * 1024)

#define DEFAULT_TARGET_ROWS 300

#define TUPLE_NUM 100

#define IS_HALFVEC(oid) (oid == HALF_L2_FUNC_OID || oid == HALF_IP_FUNC_OID)
#define IS_SPARSEVEC(oid) (oid == SPARSE_L2_FUNC_OID || oid == SPARSE_IP_FUNC_OID || oid == SPARSE_L1_FUNC_OID)
#define IS_BITVEC(oid) (oid == BIT_JACCARD_FUNC_OID || oid == BIT_HAMMING_FUNC_OID)

enum RefineType {
    SQ8,
    FP32,
    NotRefine
};

inline bool operator==(const ItemPointerData& lhs, const ItemPointerData& rhs) {
    return (lhs.ip_blkid.bi_hi == rhs.ip_blkid.bi_hi) && (lhs.ip_blkid.bi_lo == rhs.ip_blkid.bi_lo) && (lhs.ip_posid == rhs.ip_posid);
}

template <typename T>
class VectorList {
public:
    typedef T* iterator;

public:
    VectorList()
    {
        this->p = (T*)palloc0(baseCapacity * sizeof(T));
        this->myCapacity = baseCapacity;
        this->mySize = 0;
    }

    void initialize_vector()
    {
        this->p = (T*)palloc0(baseCapacity * sizeof(T));
        this->myCapacity = baseCapacity;
        this->mySize = 0;
        return;
    }

    VectorList(uint32_t mySize)
    {
        this->myCapacity = baseCapacity + mySize;
        this->mySize = mySize;
        this->p = (T*)palloc0(myCapacity * sizeof(T));
    }

    /* caller needs to call clear() to free memory */
    ~VectorList()
    {}

    VectorList(const VectorList& v)
    {
        this->myCapacity = v.myCapacity;
        this->mySize = v.mySize;
        this->p = (T*)palloc0(this->myCapacity * sizeof(T));
        for (size_t i = 0; i < this->mySize; i++) {
            this->p[i] = v[i];
        }
    }

    VectorList(VectorList&& v)
    {
        this->myCapacity = v.myCapacity;
        this->mySize = v.mySize;
        this->p = v.p;
        v.p = nullptr;
        v.mySize = 0;
        v.myCapacity = 0;
    }

    void push_back(const T& data)
    {
        if (this->mySize == this->myCapacity) {
            this->p = (T*)repalloc(this->p, (this->myCapacity * capacityExpansionMultiplier) * sizeof(T));
            this->myCapacity *= capacityExpansionMultiplier;
        }
        errno_t rc = memcpy_s(this->p + this->mySize, sizeof(T), &data, sizeof(T));
        securec_check(rc, "", "");
        this->mySize++;
    }

    void reserve(size_t new_cap)
    {
        if (new_cap <= this->myCapacity) {
            return;
        }
        this->p = (T*)repalloc(this->p, new_cap * sizeof(T));
        this->myCapacity = new_cap;
    }

    void resize(size_t new_size)
    {
        while (this->mySize > new_size) {
            pop();
        }
        while (this->mySize < new_size) {
            push_back(T());
        }
    }

    void removeIndex(size_t i)
    {
        size_t tail_size = (size_t)(this->mySize - i - 1);
        if (tail_size > 0) {
            errno_t rc = memmove_s(this->p + i, sizeof(T) * tail_size, this->p + i + 1, sizeof(T) * tail_size);
            securec_check(rc, "", "");
        }
        this->mySize--;
    }

    void pop_back()
    {
        if (this->mySize > 1) {
            this->mySize--;
        }
    }

    void pop()
    {
        this->mySize--;
    }

    T& back()
    {
        return *(end() - 1);
    }

    const T& back() const
    {
        return this->p[this->size() - 1];
    }

    void clear()
    {
        this->myCapacity = 0;
        this->mySize = 0;
        pfree_ext(this->p);

        p = nullptr;
    }

    void reset()
    {
        this->mySize = 0;
    }

    bool empty()
    {
        return this->mySize == 0;
    }

    void insert(iterator pos, T data)
    {
        int32_t istPos = pos - this->begin();
        if (pos >= this->begin() && pos <= this->end()) {
            if (this->mySize == this->myCapacity) {
                T* new_p = (T*)palloc0((this->myCapacity + capacityExpansionIncrement) * sizeof(T));
                for (size_t i = 0; i < mySize; i++) {
                    new_p[i] = this->p[i];
                }
                this->myCapacity += capacityExpansionIncrement;

                pfree(this->p);

                this->p = new_p;
            }

            int32_t curPos = 0;
            for (curPos = mySize; curPos > istPos; curPos--) {
                this->p[curPos] = this->p[curPos - 1];
            }

            this->p[curPos] = data;
            this->mySize++;
        }
    }

    const T& operator[](uint32_t index) const
    {
        return this->p[index];
    }

    const T& operator[](size_t index) const
    {
        return this->p[index];
    }

    const T& operator[](int index) const
    {
        return this->p[index];
    }

    T& operator[](uint32_t index)
    {
        return this->p[index];
    }

    T& operator[](size_t index)
    {
        return this->p[index];
    }

    T& operator[](int index)
    {
        return this->p[index];
    }

    VectorList& operator=(const VectorList& v)
    {
        this->myCapacity = v.myCapacity;
        this->mySize = v.mySize;
        if (this->p != NULL) {
            pfree(this->p);
        }
        this->p = (T*)palloc0(this->myCapacity * sizeof(T));
        for (size_t i = 0; i < this->mySize; i++) {
            this->p[i] = v[i];
        }
        return *this;
    }

    VectorList& operator=(VectorList&& v)
    {
        this->myCapacity = v.myCapacity;
        this->mySize = v.mySize;
        this->p = v.p;
        v.p = nullptr;
        v.mySize = 0;
        v.myCapacity = 0;
        return *this;
    }

    size_t find(const T& x) const
    {
        for (size_t i = 0; i < this->mySize; i++) {
            if (this->p[i] == x) {
                return i;
            }
        }
        return (size_t)-1;
    }

    bool contains(const T& x) const
    {
        for (size_t i = 0; i < this->mySize; i++) {
            if (this->p[i] == x) {
                return true;
            }
        }
        return false;
    }

    size_t size() const
    {
        return this->mySize;
    }

    iterator end()
    {
        return this->p + this->size();
    }

    const iterator end() const
    {
        return this->p + this->size();
    }

    iterator begin()
    {
        return this->p;
    }

    const iterator begin() const
    {
        return this->p;
    }

public:
    T* p{nullptr};
    uint32_t myCapacity{0};
    uint32_t mySize{0};
    static const uint32_t baseCapacity = 16U;
    static const uint32_t capacityExpansionIncrement = 256U;
    static const uint32_t capacityExpansionMultiplier = 2;
};

typedef struct VectorArrayData {
    int length;
    int maxlen;
    int dim;
    Size itemsize;
    char *items;
} VectorArrayData;

typedef enum {
    LSG_L2_DIST = 0,
    LSG_IP_DIST,
    LSG_COS_DIST,
    INVALID_LSG_DIST
} LsgDistType;

typedef struct PQParams {
    int pqM;
    int pqKsub;
    int funcType;
    int dim;
    size_t subItemSize;
    char *pqTable;
} PQParams;

/* DiskAnn PQ Params */

typedef struct DiskPQParams {
    int pqChunks = 512;
    int funcType = 0;
    int dim = 4096;
    char *pqTable = nullptr;
    uint32_t *offsets = nullptr;
    char *tablesTransposed = nullptr;
    char *centroids = nullptr;
} DiskPQParams;

/* Sampling context structure */
typedef struct {
    Relation onerel;          /* Relation being sampled */
    Buffer targbuffer;        /* Current buffer */
    Page targpage;            /* Current page */
    BlockNumber targblock;    /* Current block number */
    TransactionId OldestXmin; /* Oldest transaction ID */
    double liverows;          /* Number of live rows */
    double deadrows;          /* Number of dead rows */
    double samplerows;        /* Number of sampled rows */
    int64 targrows;           /* Target number of rows to sample */
    int64 numrows;            /* Current number of sampled rows */
    double rowstoskip;        /* Number of rows to skip */
    double rstate;           /* Random state for sampling */
    bool isAnalyzing;         /* Whether we're analyzing */
    bool estimateTableRownum;  /* Whether to estimate table row count */
} SamplingContext;

#define VECTOR_ARRAY_SIZE(_length, _size) (sizeof(VectorArrayData) + (_length) * MAXALIGN(_size))

typedef VectorArrayData * VectorArray;

typedef struct st_pq_func {
    bool inited;
    void *handle;
    int (*ComputePQTable)(VectorArray samples, PQParams *params);
    int (*ComputeVectorPQCode)(float *vector, const PQParams *params, uint8 *pqCode, size_t pqCode_size);
    int (*GetPQDistanceTableSdc)(const PQParams *params, float *pqDistanceTable, size_t pqDistanceTable_size);
    int (*GetPQDistanceTableAdc)(float *vector, const PQParams *params, float *pqDistanceTable,
                                 size_t pqDistanceTable_size);
    int (*GetPQDistance)(const uint8 *basecode, const uint8 *querycode, const PQParams *params,
                         const float *pqDistanceTable, float *pqDistance, size_t basecode_size,
                         size_t querycode_size, size_t pqDistanceTable_size, size_t pqDistance_size);
} pq_func_t;
extern pq_func_t g_pq_func;

typedef struct st_npu_func {
    bool inited;
    void *handle;
    int (*InitNPU)(int *useNPUDevices, int devNum);
    int (*MatrixMulOnNPU)(float *matrixA, float *matrixB, float *resMatrix, int paramM, int paramN, int paramK,
        uint8_t **matrixACacheAddr, int devIdx, bool cacheMatrixA);
    int (*ReleaseNPU)(void);
    void (*ReleaseNPUCache)(uint8_t **cacheAddr, int devIdx);
} npu_func_t;
extern npu_func_t g_npu_func;

typedef struct st_diskann_pq_func {
    bool inited;
    void *handle;
    int (*ComputePQTable)(VectorArray samples, DiskPQParams *params);
    int (*ComputeVectorPQCode)(VectorArray baseData, const DiskPQParams *params, uint8_t *pqCode);
    int (*GetPQDistanceTable)(char *vec, const DiskPQParams *params, float *pqDistanceTable);
    int (*GetPQDistance)(const uint8_t *basecode, const DiskPQParams *params,
                         const float *pqDistanceTable, float &pqDistance);
} diskann_pq_func_t;
extern diskann_pq_func_t g_diskann_pq_func;

static inline Pointer VectorArrayGet(VectorArray arr, int offset)
{
    return ((char *) arr->items) + (offset * arr->itemsize);
}

static inline void VectorArraySet(VectorArray arr, int offset, Pointer val)
{
    errno_t rc = memcpy_s(VectorArrayGet(arr, offset), VARSIZE_ANY(val), val, VARSIZE_ANY(val));
    securec_check_c(rc, "\0", "\0");
}

Size VectorItemSize(int dimensions);
Size HalfvecItemSize(int dimensions);
Size BitItemSize(int dimensions);
void VectorUpdateCenter(Pointer v, int dimensions, const float *x);
void HalfvecUpdateCenter(Pointer v, int dimensions, const float *x);
void BitUpdateCenter(Pointer v, int dimensions, const float *x);
void VectorSumCenter(Pointer v, float *x);
void HalfvecSumCenter(Pointer v, float *x);
void BitSumCenter(Pointer v, float *x);
VectorArray VectorArrayInit(int maxlen, int dimensions, Size itemsize);
void VectorArrayFree(VectorArray arr);
void EstimateRows(Relation onerel, double *totalrows);
void GetTupleFromHeap(Relation relation, ItemPointer tid, HeapTuple tuple);
int GetFunctionType(FmgrInfo *procinfo, FmgrInfo *normprocinfo);
int PQInit();
void PQUinit();
int DiskAnnPQInit();
void DiskAnnPQUinit();
LsgDistType GetLsgfunctionType(FmgrInfo *procinfo, FmgrInfo *normprocinfo);
bool CanUseMmap(Relation index);

typedef struct MmapShmemVal {
    BlockNumber blockNum;
    bool isMmap;
    void* mptr = NULL;
} MmapShmemVal;

typedef struct MmapShmem {
    BufferTag key;
    int mfd;
    size_t totalSize;       // file size
    uint32 mmapPage;        // Page size
    BlockNumber numPerPage; // total BlockNumber per page size
    uint32 maxBlock;        // maxBlock =  totalSize / 8K
    bool isUStore;
    bool isInit =  false;
    MmapShmemVal* mMate = NULL;
    MmapShmemVal mShmem[RELSEG_SIZE];
    MmapShmem* next;
} MmapShmem;

#define MAX_MMAP_BACKENDS 128
#define NUM_MMAP_PARTITIONS (NUM_BUFFER_PARTITIONS / MAX_MMAP_BACKENDS)
#define MMAP_FILE_MAX_SIZE (RELSEG_SIZE * BLCKSZ)
#ifdef __x86_64__
#define MMAP_PAGE_SIZE 0
#else
#define MMAP_PAGE_SIZE sysconf(_SC_PAGESIZE)
#endif

extern uint32 g_mmapOff;
static inline uint32 InitMmapOff()
{
    if (unlikely(MMAP_PAGE_SIZE == 0)) {
        return 0;
    }
    uint32 ret = 0;
    if (MMAP_PAGE_SIZE < BLCKSZ) {
        ret = ((BLCKSZ % MMAP_PAGE_SIZE) == 0) ? BLCKSZ : 0;
    } else {
        ret = ((MMAP_PAGE_SIZE % BLCKSZ) == 0) ? MMAP_PAGE_SIZE : 0;
    }
    return ret;
}
extern void MmapShmemInit(void);
Size MmapShmemSize();
void InitParamsMetaPage(Relation index, PQParams* params, bool* enablePQ, bool trymmap);
void GetMMapMetaPageInfo(Relation index, int* m, void** entryPoint, bool trymmap);
bool IsRelnodeMmapLoad(Oid relNode);
bool IsDBnodeMmapLoad(Oid dbNode);
#endif
