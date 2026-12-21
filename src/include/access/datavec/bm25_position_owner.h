/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * openGauss is licensed under Mulan PSL v2.
 * http://license.coscl.org.cn/MulanPSL2
 */
#ifndef BM25_POSITION_OWNER_H
#define BM25_POSITION_OWNER_H

#include <memory>
#include <new>

#include "utils/memutils.h"

namespace bm25_position {

// Backend ERROR uses longjmp, so automatic C++ destructors alone cannot own
// resources that survive an ERROR-capable call. Keep the object in a child
// context with one reset callback; normal returns and C++ exceptions delete
// that context immediately. T's constructor must not call backend functions.
template <typename T>
class BackendScopedOwner {
public:
    BackendScopedOwner()
        : context_(AllocSetContextCreate(CurrentMemoryContext, "BM25 C++ operation resources",
              ALLOCSET_SMALL_MINSIZE, ALLOCSET_SMALL_INITSIZE, ALLOCSET_SMALL_MAXSIZE)), object_(nullptr)
    {
        try {
            void* memory = MemoryContextAlloc(context_, sizeof(Object));
            object_ = new (memory) Object{};
            object_->callback.func = Destroy;
            object_->callback.arg = std::shared_ptr<void>(std::shared_ptr<void>(), object_);
            MemoryContextRegisterResetCallback(context_, &object_->callback);
        } catch (...) {
            MemoryContextDelete(context_);
            throw;
        }
    }

    ~BackendScopedOwner()
    {
        MemoryContextDelete(context_);
    }

    T& Get()
    {
        return object_->value;
    }

    MemoryContext Context() const
    {
        return context_;
    }

    BackendScopedOwner(const BackendScopedOwner&) = delete;
    BackendScopedOwner& operator=(const BackendScopedOwner&) = delete;

private:
    struct Object {
        MemoryContextCallback callback;
        T value;
    };

    static void Destroy(std::shared_ptr<void> handle)
    {
        static_cast<Object*>(handle.get())->~Object();
    }

    MemoryContext context_;
    Object* object_;
};

} // namespace bm25_position

#endif
