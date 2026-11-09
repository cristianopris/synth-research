#include "cell.h"
#include "proto.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void hexs(const char *p, int n) { for (int i = 0; i < n; i++) printf("%02x", (unsigned char) p[i]); }
static void uu(const char *name, const pg_uuid_t *u) { char t[37]; uuid_to_text(u, t); printf(" %s=%s", name, t); }

int main(void)
{
    static char line[65536];
    static char bin[32768];
    while (fgets(line, sizeof(line), stdin))
    {
        size_t n = strlen(line);
        while (n && (line[n - 1] == '\n' || line[n - 1] == '\r')) line[--n] = 0;
        size_t bl = n / 2;
        for (size_t i = 0; i < bl; i++) { unsigned v; sscanf(line + 2 * i, "%2x", &v); bin[i] = (char) v; }
        ReqFrame r;
        if (!rq_parse(bin, (uint32) bl, &r)) { printf("PARSE FAILED\n"); continue; }
        /* rq_parse rejects trailing garbage? it only checks rd.err; check we consumed everything via lengths */
        printf("op=%d deadline=%u", r.op, r.deadline_ms);
        uu("user", &r.user); uu("key", &r.key);
        printf(" cred="); if (r.has_cred) hexs(r.cred, 16); else printf("-");
        printf(" hash="); if (r.hash) hexs(r.hash, 32); else printf("-");
        uu("u1", &r.u1); uu("u2", &r.u2); uu("u3", &r.u3); uu("u4", &r.u4);
        printf(" s1=%u:%.*s s2=%u:%.*s media=%d\n", r.s1n, (int) r.s1n, r.s1 ? r.s1 : "", r.s2n, (int) r.s2n, r.s2 ? r.s2 : "", r.has_media ? 1 : 0);
    }
    return 0;
}

/* shims for the server symbols util.c references */
void *palloc(Size s) { return malloc(s); }
void *repalloc(void *p, Size s) { return realloc(p, s); }
void pfree(void *p) { free(p); }
int cell_k = 2;
