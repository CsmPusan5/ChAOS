#ifndef CHAOS_CLI_PARSE_H
#define CHAOS_CLI_PARSE_H

#include <errno.h>
#include <limits.h>
#include <math.h>
#include <stdlib.h>

/* Strict command-line parsers: reject trailing junk, overflow and NaN/Inf. */
static inline int cli_parse_int(const char *text, int min_value,
                                int max_value, int *out) {
    if (!text || !*text || !out) return 0;
    errno = 0;
    char *end = NULL;
    long value = strtol(text, &end, 10);
    if (errno == ERANGE || end == text || *end != '\0' ||
        value < min_value || value > max_value)
        return 0;
    *out = (int)value;
    return 1;
}

static inline int cli_parse_uint(const char *text, unsigned *out) {
    if (!text || !*text || !out || text[0] == '-') return 0;
    errno = 0;
    char *end = NULL;
    unsigned long value = strtoul(text, &end, 10);
    if (errno == ERANGE || end == text || *end != '\0' || value > UINT_MAX)
        return 0;
    *out = (unsigned)value;
    return 1;
}

static inline int cli_parse_double(const char *text, double *out) {
    if (!text || !*text || !out) return 0;
    errno = 0;
    char *end = NULL;
    double value = strtod(text, &end);
    if (errno == ERANGE || end == text || *end != '\0' || !isfinite(value))
        return 0;
    *out = value;
    return 1;
}

#endif
