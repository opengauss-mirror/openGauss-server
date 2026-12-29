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
 * CurlUtils.h
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/gs_policy/CurlUtils.h
 *
 * -------------------------------------------------------------------------
 */
#ifndef SRC_LIBS_LIBCURL_CURLUTILS_H_
#define SRC_LIBS_LIBCURL_CURLUTILS_H_

#include <string>
#include <iostream>
#include "curl/curl.h"

class CurlUtils
{
public:
    CurlUtils();
    ~CurlUtils();
    void initialize(bool withSSL, const std::string certificate, const std::string user, const std::string password);
    bool http_post_file_request(const std::string url, const std::string fileName, bool connection_testing = false);
private:
    bool m_withSSL;
    std::string m_certificate;
    std::string m_user;
    std::string m_password;
    CURL* m_curlForPost;
};

#endif /* SRC_LIBS_LIBCURL_CURLUTILS_H_ */
