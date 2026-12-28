/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#include "qpid/dispatch/bitmask.h"

#include "test_case.h"

#include <stdint.h>
#include <stdio.h>

// Walk the mask and compare the bits visited with the expected ones (bits 0 to 63 only).
//
static char *check_walk(qd_bitmask_t *mask, uint64_t expected)
{
    uint64_t seen = 0;
    int      bit;
    int      unused;

    for (QD_BITMASK_EACH(mask, bit, unused)) {
        if (bit < 64)
            seen |= ((uint64_t) 1) << bit;
    }

    return seen == expected ? 0 : "walk did not visit exactly the bits that are set";
}


// Clear the lowest bits, then set higher ones, without reading the mask in between.
// The lower bits that are still set must not be skipped.
//
static char *test_set_after_clearing_first(void *context)
{
    qd_bitmask_t *mask = qd_bitmask(0);

    for (int bit = 1; bit <= 4; bit++)
        qd_bitmask_set_bit(mask, bit);
    qd_bitmask_clear_bit(mask, 1);
    qd_bitmask_clear_bit(mask, 2);
    qd_bitmask_set_bit(mask, 5);
    qd_bitmask_set_bit(mask, 6);

    char *result = check_walk(mask, 0x78);  // 3, 4, 5, 6
    if (!result) {
        int first = -1;
        if (!qd_bitmask_first_set(mask, &first) || first != 3)
            result = "first set bit is not 3";
        else if (qd_bitmask_cardinality(mask) != 4)
            result = "cardinality is not 4";
    }

    qd_bitmask_free(mask);
    return result;
}


// Empty the mask bit by bit, then set one bit again.
//
static char *test_set_after_clearing_all(void *context)
{
    qd_bitmask_t *mask = qd_bitmask(0);

    qd_bitmask_set_bit(mask, 3);
    qd_bitmask_clear_bit(mask, 3);
    char *result = check_walk(mask, 0);
    if (!result) {
        qd_bitmask_set_bit(mask, 4);
        qd_bitmask_clear_bit(mask, 4);
        qd_bitmask_set_bit(mask, 7);
        result = check_walk(mask, 0x80);
    }

    qd_bitmask_free(mask);
    return result;
}


int bitmask_tests(void)
{
    int   result     = 0;
    char *test_group = "bitmask_tests";

    TEST_CASE(test_set_after_clearing_first, 0);
    TEST_CASE(test_set_after_clearing_all, 0);

    return result;
}
