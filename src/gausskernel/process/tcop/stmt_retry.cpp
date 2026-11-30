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
 * Portions Copyright (c) 2021, openGauss Contributors
 *
 * -------------------------------------------------------------------------
 *
 * stmt_retry.cpp
 *
 * IDENTIFICATION
 *    src/gausskernel/process/tcop/stmt_retry.cpp
 *
 * -------------------------------------------------------------------------
 */
#include "postgres.h"
#include "utils/guc.h"

#include <cctype>

/* Validate the retained retry_ecode_list configuration parameter. */
const int ECODE_LENGTH = 5;

typedef enum {
    FINDING_CODE_FIRST_CH, /* try to find the first char of a error code */
    FINDING_CODE_CH,       /* try to find a normal char (except first char) of a error code */
    FINDING_SEPARATOR,     /* try to find a separator between error code */
} FindState;

/*
 * @Description: checking given error code list is valid or not.
 */
static bool validate_errcodes(const char* errcodes, size_t length)
{
    if (errcodes == NULL || length < ECODE_LENGTH)
        return false;

    char ch;
    FindState state = FINDING_CODE_FIRST_CH;
    size_t ecode_len = 0;
    int found_ecode = 0;

    for (size_t i = 0; i < length; ++i) {
        ch = errcodes[i];
        bool is_alpha = std::isupper(static_cast<unsigned char>(ch));
        bool is_digit = std::isdigit(static_cast<unsigned char>(ch));
        bool is_space = std::isspace(static_cast<unsigned char>(ch));
        bool is_valid_ecode_ch = (is_alpha || is_digit);

        if (!is_valid_ecode_ch && !is_space)
            return false;

        /*
         * parse error code
         * if reaching here meaning current item is a valid error code char or a separator char.
         */
        switch (state) {
            case FINDING_CODE_FIRST_CH:
                if (is_valid_ecode_ch) {
                    ++ecode_len;
                    state = FINDING_CODE_CH;
                }
                /* if get a space here, just continue */
                break;

            case FINDING_CODE_CH:
                if (is_valid_ecode_ch) {
                    if (++ecode_len == ECODE_LENGTH) {
                        state = FINDING_SEPARATOR;
                        ++found_ecode;
                        ecode_len = 0;
                    }
                } else {
                    return false;
                }
                break;

            case FINDING_SEPARATOR:
                if (is_space) {
                    state = FINDING_CODE_FIRST_CH;
                    ;
                } else {
                    return false;
                }
                break;

            default: /* should not reach here */
                return false;
        }
    }

    return (state != FINDING_CODE_CH && found_ecode > 0);
}

/*
 * @Description: callback function for guc checking.
 */
bool check_errcode_list(char** newval, void** extra, GucSource source)
{
    return validate_errcodes(*newval, strlen(*newval));
}
