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

/*
 * src/include/regex/regerrs.h
 */
#ifndef REGERRS_H
#define REGERRS_H

{REG_OKAY, "REG_OKAY", "no errors detected"},

    {REG_NOMATCH, "REG_NOMATCH", "failed to match"},

    {REG_BADPAT, "REG_BADPAT", "invalid regexp (reg version 0.8)"},

    {REG_ECOLLATE, "REG_ECOLLATE", "invalid collating element"},

    {REG_ECTYPE, "REG_ECTYPE", "invalid character class"},

    {REG_EESCAPE, "REG_EESCAPE", "invalid escape \\ sequence"},

    {REG_ESUBREG, "REG_ESUBREG", "invalid backreference number"},

    {REG_EBRACK, "REG_EBRACK", "brackets [] not balanced"},

    {REG_EPAREN, "REG_EPAREN", "parentheses () not balanced"},

    {REG_EBRACE, "REG_EBRACE", "braces {} not balanced"},

    {REG_BADBR, "REG_BADBR", "invalid repetition count(s)"},

    {REG_ERANGE, "REG_ERANGE", "invalid character range"},

    {REG_ESPACE, "REG_ESPACE", "out of memory"},

    {REG_BADRPT, "REG_BADRPT", "quantifier operand invalid"},

    {REG_ASSERT, "REG_ASSERT", "\"cannot happen\" -- you found a bug"},

    {REG_INVARG, "REG_INVARG", "invalid argument to regex function"},

    {REG_MIXED, "REG_MIXED", "character widths of regex and string differ"},

    {REG_BADOPT, "REG_BADOPT", "invalid embedded option"},

    {REG_ETOOBIG, "REG_ETOOBIG", "regular expression is too complex"},

#endif /* REGERRS_H */
