/*
 * rmgr.c — the custom WAL resource manager "cell" (id 130): one record type, an EffectBatch (Coder 1).
 *
 * rmgr_insert is called by a writer inside its transaction, before commit. Redo (startup process, i.e. on a
 * standby or in crash recovery) pushes the batch with the record's xid into the apply queue; the serving worker
 * applies it once that transaction is known to have committed.
 */
#include "postgres.h"

#include "cell.h"

#include "access/xact.h"
#include "access/xlog.h"
#include "access/xlog_internal.h"
#include "access/xloginsert.h"
#include "access/xlogreader.h"
#include "lib/stringinfo.h"

static void
cell_redo(XLogReaderState *record)
{
    uint8 info = XLogRecGetInfo(record) & ~XLR_INFO_MASK;

    if (info != CELL_XLOG_EFFECTS)
        elog(PANIC, "cell_redo: unknown record type %u", info);
    queue_push(Q_APPLY, XLogRecGetXid(record), XLogRecGetData(record), (uint32) XLogRecGetDataLen(record));
}

static void
cell_desc(StringInfo buf, XLogReaderState *record)
{
    uint8 info = XLogRecGetInfo(record) & ~XLR_INFO_MASK;

    if (info == CELL_XLOG_EFFECTS)
        appendStringInfo(buf, "effects %u bytes", (unsigned) XLogRecGetDataLen(record));
}

static const char *
cell_identify(uint8 info)
{
    return (info & ~XLR_INFO_MASK) == CELL_XLOG_EFFECTS ? "EFFECTS" : NULL;
}

static const RmgrData cell_rmgr = {
    .rm_name = CELL_RMGR_NAME,
    .rm_redo = cell_redo,
    .rm_desc = cell_desc,
    .rm_identify = cell_identify,
};

void
rmgr_register(void)
{
    RegisterCustomRmgr(CELL_RMGR_ID, &cell_rmgr);
}

XLogRecPtr
rmgr_insert(const char *batch, uint32 len)
{
    /* The record carries the transaction's xid; make sure there is one (redo treats xid 0 as "committed"). */
    (void) GetCurrentTransactionId();
    XLogBeginInsert();
    XLogRegisterData(batch, len);
    return XLogInsert(CELL_RMGR_ID, CELL_XLOG_EFFECTS);
}
