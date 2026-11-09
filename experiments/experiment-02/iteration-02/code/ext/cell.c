/*
 * cell.c — extension entry point: GUCs, shared memory hooks, background workers, custom rmgr.
 * Owner: Designer. Everything else lives in the files named in cell.h.
 */
#include "cell.h"

#include "fmgr.h"
#include "miscadmin.h"
#include "postmaster/bgworker.h"
#include "storage/ipc.h"
#include "utils/guc.h"

PG_MODULE_MAGIC;

char *cell_name;
int cell_group;
char *cell_member;
char *cell_members;
char *cell_all;
int cell_k;
char *cell_secret;
int cell_p_budget_mb;

static shmem_request_hook_type prev_shmem_request_hook = NULL;
static shmem_startup_hook_type prev_shmem_startup_hook = NULL;

static void
cell_request_hook(void)
{
    if (prev_shmem_request_hook)
        prev_shmem_request_hook();
    cell_shmem_request();
}

static void
cell_startup_hook(void)
{
    if (prev_shmem_startup_hook)
        prev_shmem_startup_hook();
    cell_shmem_startup();
}

static void
register_worker(const char *name, const char *fn, int start_time, Datum arg, int restart_s)
{
    BackgroundWorker w;

    memset(&w, 0, sizeof(w));
    snprintf(w.bgw_name, BGW_MAXLEN, "%s", name);
    snprintf(w.bgw_type, BGW_MAXLEN, "cell");
    w.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
    w.bgw_start_time = start_time;
    w.bgw_restart_time = restart_s;
    snprintf(w.bgw_library_name, BGW_MAXLEN, "cell");
    snprintf(w.bgw_function_name, BGW_MAXLEN, "%s", fn);
    w.bgw_main_arg = arg;
    w.bgw_notify_pid = 0;
    RegisterBackgroundWorker(&w);
}

void
_PG_init(void)
{
    if (!process_shared_preload_libraries_in_progress)
        ereport(ERROR, (errmsg("cell must be loaded via shared_preload_libraries")));

    DefineCustomStringVariable("cell.name", "This cell's name", NULL, &cell_name, "cell1a", PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomIntVariable("cell.group", "This cell's group (1..K)", NULL, &cell_group, 1, 1, 64, PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomStringVariable("cell.member", "Member letter a|b|c", NULL, &cell_member, "a", PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomStringVariable("cell.members", "The group's three cell names, comma separated", NULL, &cell_members, "cell1a,cell1b,cell1c", PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomStringVariable("cell.all", "Every cell as name:group, comma separated", NULL, &cell_all, "cell1a:1,cell1b:1,cell1c:1", PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomIntVariable("cell.k", "Number of groups", NULL, &cell_k, 1, 1, 64, PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomStringVariable("cell.secret", "Cluster secret (hex)", NULL, &cell_secret, "00", PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomIntVariable("cell.p_budget_mb", "Byte budget of the foreign post replica (MiB)", NULL, &cell_p_budget_mb, 128, 1, 4096, PGC_POSTMASTER, 0, NULL, NULL, NULL);
    MarkGUCPrefixReserved("cell");

    prev_shmem_request_hook = shmem_request_hook;
    shmem_request_hook = cell_request_hook;
    prev_shmem_startup_hook = shmem_startup_hook;
    shmem_startup_hook = cell_startup_hook;

    rmgr_register();

    /* Serving worker and agent start on primaries and hot standbys; writers only once recovery finished. */
    register_worker("cell serving", "serving_worker_main", BgWorkerStart_ConsistentState, Int32GetDatum(0), 1);
    register_worker("cell agent", "agent_worker_main", BgWorkerStart_ConsistentState, Int32GetDatum(0), 1);
    for (int i = 0; i < CELL_WRITERS; i++)
    {
        char name[32];
        snprintf(name, sizeof(name), "cell writer %d", i);
        register_worker(name, "writer_worker_main", BgWorkerStart_RecoveryFinished, Int32GetDatum(i), 1);
    }
}
