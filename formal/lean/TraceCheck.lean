import AydbFormal
import AydbFormal.Json

set_option autoImplicit false

/-!
  Executable trace-refinement oracle `aydb-trace-check`.

  Verifies Schema v1 NDJSON execution traces exported from `aydb`'s live
  storage engine, SQLite VTab adapter, `UniqueProtocol`, `WalLinks`, and `judge`
  tests against the mechanized Lean 4 state machines (`TxFsm`, `UniqueProtocol`,
  and `WalRecovery`).

  Zero `import Lean`, zero `partial`, zero `unsafe`, zero `sorry`.
-/

namespace AydbFormal.TraceCheck

open AydbFormal.Json
open AydbFormal.TxFsm
open AydbFormal.UniqueProtocol
open AydbFormal.WalRecovery

private def isBlankLine (line : String) : Bool :=
  line.toList.all (fun c => c == ' ' || c == '\t' || c == '\r' || c == '\n')

private def filterNonBlank (raw : List String) : List String :=
  raw.filter (fun s => !isBlankLine s)

private def decodeList {α : Type} (dec : Json → Except String α) : List Json → Except String (List α)
  | [] => .ok []
  | j :: rest => do
      let x ← dec j
      let xs ← decodeList dec rest
      return x :: xs

private def decodeHealth (j : Json) : Except String HealthState := do
  match ← asStr j with
  | "Healthy" => .ok .healthy
  | "Poisoned" => .ok .poisoned
  | other => .error s!"unknown HealthState `{other}`"

private def decodeTxPhase (j : Json) : Except String TxPhase := do
  match ← asStr j with
  | "Active" => .ok .active
  | "Preparing" => .ok .preparing
  | "Prepared" => .ok .prepared
  | "FlushingWal" => .ok .flushingWal
  | "SyncInFlight" => .ok .syncInFlight
  | other => .error s!"unknown TxPhase `{other}`"

private def decodeWriteScope (j : Json) : Except String WriteScope := do
  match ← asStr j with
  | "Normal" => .ok .normal
  | "InternalBypass" => .ok .internalBypass
  | other => .error s!"unknown WriteScope `{other}`"

private def decodeWriteDurability (j : Json) : Except String WriteDurability := do
  match ← asStr j with
  | "BufferedFast" => .ok .bufferedFast
  | "SyncTransactional" => .ok .syncTransactional
  | other => .error s!"unknown WriteDurability `{other}`"

private def decodeFlushMode (j : Json) : Except String FlushCompleteMode := do
  match ← asStr j with
  | "PublishImmediate" => .ok .publishImmediate
  | "AwaitSync" => .ok .awaitSync
  | "HandOffGroup" => .ok .handOffGroup
  | other => .error s!"unknown FlushCompleteMode `{other}`"

private def decodeSavepointFrame (j : Json) : Except String SavepointFrame := do
  let spId ← reqInt j "sp_id"
  let isStatement ← reqBool j "is_statement"
  let recordCount ← reqNat j "record_count"
  let pendingBytes ← reqNat j "pending_bytes"
  let pendingSync ← reqBool j "pending_sync"
  let implicitTx ← reqBool j "implicit_tx"
  return {
    spId := spId
    isStatement := isStatement
    recordCount := recordCount
    pendingBytes := pendingBytes
    pendingSync := pendingSync
    implicitTx := implicitTx
  }

private def decodeTxCoreState (j : Json) : Except String TxCoreState := do
  let tag ← reqStr j "tag"
  match tag with
  | "Idle" => .ok .idle
  | "InTx" =>
      let phase ← reqField j "phase" >>= decodeTxPhase
      let depth ← reqNat j "depth"
      let ownerConn ← reqOptNat j "owner_conn"
      let pendingRecordCount ← reqNat j "pending_record_count"
      let pendingBytes ← reqNat j "pending_bytes"
      let pendingSync ← reqBool j "pending_sync"
      let syncDurabilityUpgrade ← reqBool j "sync_durability_upgrade"
      let vtabs ← reqArr j "vtabs" >>= decodeList asNat
      let syncedVtabs ← reqArr j "synced_vtabs" >>= decodeList asNat
      let savepoints ← reqArr j "savepoints" >>= decodeList decodeSavepointFrame
      let statementSavepointActive ← reqBool j "statement_savepoint_active"
      return .inTx {
        phase := phase
        depth := depth
        ownerConn := ownerConn
        pendingRecordCount := pendingRecordCount
        pendingBytes := pendingBytes
        pendingSync := pendingSync
        syncDurabilityUpgrade := syncDurabilityUpgrade
        vtabs := vtabs
        syncedVtabs := syncedVtabs
        savepoints := savepoints
        statementSavepointActive := statementSavepointActive
      }
  | other => .error s!"unknown TxCoreState tag `{other}`"

private def decodeTxMachine (j : Json) : Except String TxMachine := do
  let health ← reqField j "health" >>= decodeHealth
  let state ← reqField j "state" >>= decodeTxCoreState
  return { health := health, state := state }

private def decodeTxEvent (j : Json) : Except String TxEvent := do
  let tag ← reqStr j "tag"
  match tag with
  | "Begin" => .ok .begin
  | "BeginForConn" =>
      let connId ← reqNat j "conn_id"
      .ok (.beginForConn connId)
  | "BeginVtab" =>
      let connId ← reqNat j "conn_id"
      let vtabId ← reqNat j "vtab_id"
      .ok (.beginVtab connId vtabId)
  | "AttachVtab" =>
      let connId ← reqNat j "conn_id"
      let vtabId ← reqNat j "vtab_id"
      .ok (.attachVtab connId vtabId)
  | "DetachVtab" =>
      let connId ← reqNat j "conn_id"
      let vtabId ← reqNat j "vtab_id"
      .ok (.detachVtab connId vtabId)
  | "VtabSync" =>
      let vtabId ← reqNat j "vtab_id"
      let dur ← reqField j "durability" >>= decodeWriteDurability
      .ok (.vtabSync vtabId dur)
  | "RecordWrite" =>
      let scope ← reqField j "scope" >>= decodeWriteScope
      let dur ← reqField j "durability" >>= decodeWriteDurability
      let rc ← reqNat j "record_count"
      let bb ← reqNat j "batch_bytes"
      let maxB ← reqNat j "max_transaction_bytes"
      .ok (.recordWrite scope dur rc bb maxB)
  | "InvalidatePrepare" => .ok .invalidatePrepare
  | "BeginPrepare" =>
      let dur ← reqField j "durability" >>= decodeWriteDurability
      .ok (.beginPrepare dur)
  | "FinishPrepare" =>
      let okFlag ← reqBool j "ok"
      .ok (.finishPrepare okFlag)
  | "Savepoint" =>
      let ownerConn ← reqOptNat j "owner_conn"
      let spId ← reqInt j "sp_id"
      let isStmt ← reqBool j "is_statement"
      let checkPoison ← reqBool j "check_poison"
      .ok (.savepoint ownerConn spId isStmt checkPoison)
  | "ReleaseSavepoint" =>
      let connId ← reqOptNat j "conn_id"
      let spId ← reqInt j "sp_id"
      .ok (.releaseSavepoint connId spId)
  | "RollbackToSavepoint" =>
      let connId ← reqOptNat j "conn_id"
      let spId ← reqInt j "sp_id"
      .ok (.rollbackToSavepoint connId spId)
  | "PlanCommit" =>
      let connId ← reqOptNat j "conn_id"
      let dsa ← reqBool j "defer_sync_allowed"
      let cg ← reqBool j "can_group"
      let hmc ← reqBool j "has_metadata_changes"
      let blec ← reqBool j "buf_len_exceeds_chunk"
      .ok (.planCommit connId dsa cg hmc blec)
  | "EnterWalFlush" =>
      let dsb ← reqBool j "defer_sync_barrier"
      .ok (.enterWalFlush dsb)
  | "CompleteWalFlush" =>
      let mode ← reqField j "mode" >>= decodeFlushMode
      .ok (.completeWalFlush mode)
  | "FinishSyncCommit" =>
      let okFlag ← reqBool j "ok"
      .ok (.finishSyncCommit okFlag)
  | "Rollback" =>
      let connId ← reqOptNat j "conn_id"
      .ok (.rollback connId)
  | "MarkPoisoned" => .ok .markPoisoned
  | other => .error s!"unknown TxEvent tag `{other}`"

private def decodeTxEffect (j : Json) : Except String TxEffect := do
  let tag ← reqStr j "tag"
  match tag with
  | "InitTxData" => .ok .initTxData
  | "AppendTxBatch" =>
      let rb ← reqBool j "reset_buf"
      let ru ← reqBool j "record_undo"
      .ok (.appendTxBatch rb ru)
  | "VtabSyncOutcome" =>
      let allSynced ← reqBool j "all_synced"
      .ok (.vtabSyncOutcome allSynced)
  | "RunPrepare" =>
      let ed ← reqField j "effective_durability" >>= decodeWriteDurability
      .ok (.runPrepare ed)
  | "CaptureSavepointPayload" =>
      let spId ← reqInt j "sp_id"
      let isStmt ← reqBool j "is_statement"
      let zbo ← reqBool j "zero_buf_offset"
      .ok (.captureSavepointPayload spId isStmt zbo)
  | "TruncateSavepointPayloads" =>
      let newLen ← reqNat j "new_len"
      let cou ← reqBool j "clear_overlay_undo"
      let csbu ← reqBool j "clear_stmt_blob_undo"
      .ok (.truncateSavepointPayloads newLen cou csbu)
  | "CommitImplicitTx" => .ok .commitImplicitTx
  | "BumpUniqueGenIfModified" => .ok .bumpUniqueGenIfModified
  | "RestoreTxToStart" => .ok .restoreTxToStart
  | "RestoreSavepointPayload" =>
      let index ← reqNat j "index"
      let cpb ← reqBool j "clear_pending_buf"
      .ok (.restoreSavepointPayload index cpb)
  | "DecDepthDone" => .ok .decDepthDone
  | "EnsurePreparedBeforeCommit" =>
      let ed ← reqField j "effective_durability" >>= decodeWriteDurability
      .ok (.ensurePreparedBeforeCommit ed)
  | "FallbackFullCommit" => .ok .fallbackFullCommit
  | "DrainPendingGroup" => .ok .drainPendingGroup
  | "ClearEmptyOverlay" => .ok .clearEmptyOverlay
  | "FlushWal" =>
      let dur ← reqField j "durability" >>= decodeWriteDurability
      let rc ← reqNat j "record_count"
      let dsb ← reqBool j "defer_sync_barrier"
      .ok (.flushWal dur rc dsb)
  | "PublishCommittedTx" => .ok .publishCommittedTx
  | "ReturnAwaitingSync" => .ok .returnAwaitingSync
  | "HandOffPendingGroup" => .ok .handOffPendingGroup
  | "PoisonEngineInterruptedSync" => .ok .poisonEngineInterruptedSync
  | "PoisonEngineSyncFailed" => .ok .poisonEngineSyncFailed
  | "RestoreStartMetaAndRelease" => .ok .restoreStartMetaAndRelease
  | other => .error s!"unknown TxEffect tag `{other}`"

private def decodeTxError (j : Json) : Except String TxError := do
  let tag ← reqStr j "tag"
  match tag with
  | "Poisoned" => .ok .poisoned
  | "Busy" => .ok .busy
  | "TxBudgetExceeded" => .ok .txBudgetExceeded
  | "TooManyRecords" => .ok .tooManyRecords
  | "UnknownSavepoint" =>
      let spId ← reqInt j "sp_id"
      .ok (.unknownSavepoint spId)
  | "InvalidPhase" => .ok .invalidPhase
  | other => .error s!"unknown TxError tag `{other}`"

private def decodeTxOutcome (j : Json) : Except String TxOutcome := do
  match ← reqStr j "status" with
  | "Ok" =>
      let effs ← reqArr j "effects" >>= decodeList decodeTxEffect
      .ok (.ok effs)
  | "Err" =>
      let err ← reqField j "error" >>= decodeTxError
      .ok (.err err)
  | other => .error s!"unknown TxOutcome status `{other}`"

private def verifyTxFsmSteps :
    List String → Nat → Option TxMachine → Except String Nat
  | [], count, _ =>
      if count == 0 then
        .error "tx_fsm trace contains zero steps"
      else
        .ok count
  | line :: rest, idx, prevPost => do
      let j ← parseJson line
      let kind ← reqStr j "kind"
      if kind != "step" then
        .error s!"tx_fsm seq {idx}: expected kind=\"step\", got `{kind}`"
      else
        let seq ← reqNat j "seq"
        if seq != idx then
          .error s!"tx_fsm seq mismatch: expected {idx}, got {seq}"
        else
          let pre ← reqField j "pre" >>= decodeTxMachine
          match prevPost with
          | some prev =>
              if pre != prev then
                .error s!"tx_fsm seq {seq}: trace continuity mismatch"
              else pure ()
          | none => pure ()
          if !txWellFormedBool pre then
            .error s!"tx_fsm seq {seq}: pre-state failed txWellFormedBool"
          else pure ()
          let ev ← reqField j "event" >>= decodeTxEvent
          let post ← reqField j "post" >>= decodeTxMachine
          let outcome ← reqField j "outcome" >>= decodeTxOutcome
          let (actualPost, actualOutcome) := AydbFormal.TxFsm.step pre ev
          if !txWellFormedBool actualPost then
            .error s!"tx_fsm seq {seq}: actual post-state failed txWellFormedBool"
          else if actualPost != post then
            .error s!"tx_fsm seq {seq}: post-state mismatch against Lean step: expected {reprStr post}, got {reprStr actualPost}"
          else if actualOutcome != outcome then
            .error s!"tx_fsm seq {seq}: outcome mismatch against Lean step: expected {reprStr outcome}, got {reprStr actualOutcome}"
          else
            verifyTxFsmSteps rest (idx + 1) (some actualPost)

private def decodeLogStream (j : Json) : Except String LogStream := do
  match ← asStr j with
  | "Sync" => .ok .sync
  | "Buffered" => .ok .buffered
  | other => .error s!"unknown LogStream `{other}`"

private def decodeWalLinksEvent (j : Json) : Except String WalLinksEvent := do
  let tag ← reqStr j "tag"
  match tag with
  | "Appended" =>
      let stream ← reqField j "stream" >>= decodeLogStream
      let lsn ← reqNat j "lsn"
      let prev ← reqNat j "prev"
      let synced ← reqBool j "synced"
      .ok (.appended stream lsn prev synced)
  | "BufSynced" => .ok .bufSynced
  | "SyncFlushed" =>
      let through ← reqNat j "through"
      .ok (.syncFlushed through)
  | "SyncFlushedAll" => .ok .syncFlushedAll
  | "Rotated" => .ok .rotated
  | other => .error s!"unknown WalLinksEvent tag `{other}`"

private def decodeStamp (j : Json) : Except String (Nat × Nat) := do
  let xs ← asArr j
  match xs with
  | [a, b] =>
      let lastApp ← asNat a
      let durable ← asNat b
      .ok (lastApp, durable)
  | _ => .error "expected 2-element integer array for stamp"

private def verifyWalLinksLines :
    List String → Nat → Option WalLinksState → Except String Nat
  | [], stepCount, _ =>
      if stepCount == 0 then
        .error "wal_links trace contains zero steps"
      else
        .ok stepCount
  | line :: rest, seqIdx, curOpt => do
      let j ← parseJson line
      match ← reqStr j "kind" with
      | "init" =>
          let base ← reqNat j "base"
          let st := WalLinksState.init base
          verifyWalLinksLines rest seqIdx (some st)
      | "step" =>
          match curOpt with
          | none => .error s!"wal_links step {seqIdx}: missing prior `init` record"
          | some cur =>
              let seq ← reqNat j "seq"
              if seq != seqIdx then
                .error s!"wal_links seq mismatch: expected {seqIdx}, got {seq}"
              else
                let ev ← reqField j "event" >>= decodeWalLinksEvent
                let expectedStamp ← reqField j "stamp" >>= decodeStamp
                let (next, actualStamp) := stepWalLinks cur ev
                if next.durable < cur.durable then
                  .error s!"wal_links seq {seq}: durable regressed from {cur.durable} to {next.durable}"
                else if actualStamp != expectedStamp then
                  .error s!"wal_links seq {seq}: stamp mismatch: expected {reprStr expectedStamp}, got {reprStr actualStamp}"
                else
                  verifyWalLinksLines rest (seqIdx + 1) (some next)
      | other => .error s!"wal_links: unexpected record kind `{other}`"

private def decodeCutKind (j : Json) : Except String CutKind := do
  match ← asStr j with
  | "Link" => .ok .link
  | "Blob" => .ok .blob
  | "PastStop" => .ok .pastStop
  | other => .error s!"unknown CutKind `{other}`"

private def decodeCut (j : Json) : Except String (Option Cut) :=
  match j with
  | .null => .ok none
  | _ => do
      let lsn ← reqNat j "lsn"
      let kind ← reqField j "kind" >>= decodeCutKind
      return some { lsn := lsn, kind := kind }

private def decodeStopFlags (j : Json) : Except String StopFlags := do
  let uf ← reqBool j "unsupported_format"
  let cs ← reqBool j "corrupt_sector"
  let re := match reqBool j "regressed_epoch" with
    | .ok b => b
    | .error _ => false
  return { unsupportedFormat := uf, corruptSector := cs, regressedEpoch := re }

private def decodeDamageReason (j : Json) : Except String WalDamageReason := do
  match ← asStr j with
  | "MissingPredecessor" => .ok .missingPredecessor
  | "UnverifiableBlob" => .ok .unverifiableBlob
  | "CorruptSector" => .ok .corruptSector
  | "AcknowledgedTailLost" => .ok .acknowledgedTailLost
  | "UnsupportedFormat" => .ok .unsupportedFormat
  | "MetadataRegressed" => .ok .metadataRegressed
  | other => .error s!"unknown WalDamageReason `{other}`"

private def decodeJudgeResult (j : Json) : Except String (Option (WalDamageReason × Nat)) :=
  match j with
  | .null => .ok none
  | _ => do
      let reason ← reqField j "reason" >>= decodeDamageReason
      let lost ← reqNat j "lost"
      return some (reason, lost)

private def verifyWalJudgeCases : List String → Nat → Except String Nat
  | [], count =>
      if count == 0 then
        .error "wal_judge trace contains zero cases"
      else
        .ok count
  | line :: rest, idx => do
      let j ← parseJson line
      let kind ← reqStr j "kind"
      if kind != "case" then
        .error s!"wal_judge seq {idx}: expected kind=\"case\", got `{kind}`"
      else
        let seq ← reqNat j "seq"
        if seq != idx then
          .error s!"wal_judge seq mismatch: expected {idx}, got {seq}"
        else
          let cut ← reqField j "cut" >>= decodeCut
          let floor ← reqNat j "floor"
          let lastGood ← reqNat j "last_good"
          let flags ← reqField j "flags" >>= decodeStopFlags
          let expected ← reqField j "result" >>= decodeJudgeResult
          let actual := AydbFormal.WalRecovery.judge cut floor lastGood flags
          if actual != expected then
            .error s!"wal_judge seq {seq}: mismatch: expected {reprStr expected}, got {reprStr actual}"
          else
            verifyWalJudgeCases rest (idx + 1)

private def optNat (j : Json) (key : String) : Except String (Option Nat) := do
  match ← reqField j key with
  | .null => .ok none
  | other => return some (← asNat other)

private structure UniqueHandleSpec where
  hid : Nat
  connId : Nat
  schemaSig : Option Nat
  unsupported : Bool
  deriving DecidableEq, Repr

private structure UniqueHandleObs where
  hid : Nat
  verifiedGen : Nat
  latchReady : Bool
  planReady : Bool
  deriving DecidableEq, Repr

private def decodeUniqueHandleSpec (j : Json) : Except String UniqueHandleSpec := do
  let hid ← reqNat j "hid"
  let connId ← reqNat j "conn_id"
  let schemaSig ← optNat j "schema_sig"
  let unsupported ← reqBool j "unsupported"
  return { hid, connId, schemaSig, unsupported }

private def decodeUniqueHandleObs (j : Json) : Except String UniqueHandleObs := do
  let hid ← reqNat j "hid"
  let verifiedGen ← reqNat j "verified_gen"
  let latchReady ← reqBool j "latch_ready"
  let planReady ← reqBool j "plan_ready"
  return { hid, verifiedGen, latchReady, planReady }

private def decodeUniqueEvent (j : Json) : Except String UniqueEvent := do
  let tag ← reqStr j "tag"
  match tag with
  | "BeginTx" =>
      let connId ← reqNat j "conn_id"
      .ok (.beginTx connId)
  | "LatchFromCommitted" =>
      let hid ← reqNat j "hid"
      .ok (.latchFromCommitted hid)
  | "WriteRow" =>
      let hid ← reqNat j "hid"
      .ok (.writeRow hid)
  | "UpdateMarker" =>
      let connId ← reqNat j "conn_id"
      let newMarker ← optNat j "new_marker"
      .ok (.updateMarker connId newMarker)
  | "CommitTx" => .ok .commitTx
  | "RollbackTx" => .ok .rollbackTx
  | "DisconnectInvalidate" =>
      let hid ← reqNat j "hid"
      .ok (.disconnectInvalidate hid)
  | other => .error s!"unknown UniqueEvent tag `{other}`"

private def lookupHandleSpec (specs : List UniqueHandleSpec) (hid : Nat) : Option UniqueHandleSpec :=
  specs.find? (fun s => s.hid == hid)

private def checkUniqueHandleObs (seq : Nat) (sys : UniqueSystem) :
    List UniqueHandleObs → Except String Unit
  | [] => .ok ()
  | obs :: rest => do
      let h := sys.handles obs.hid
      let actualLatch := latchReadyFor sys obs.hid
      let actualPlan := planUniqueReady sys obs.hid
      if h.verifiedGen > sys.committedGen then
        .error s!"unique_protocol seq {seq} hid {obs.hid}: verifiedGen exceeds committedGen"
      else if h.verifiedGen == sys.committedGen && sys.committedMarker != h.schemaSig then
        .error s!"unique_protocol seq {seq} hid {obs.hid}: INV-VTAB-1 violation (latched mismatched marker)"
      else if h.verifiedGen != obs.verifiedGen then
        .error s!"unique_protocol seq {seq} hid {obs.hid}: verified_gen mismatch: expected {obs.verifiedGen}, got {h.verifiedGen}"
      else if actualLatch != obs.latchReady then
        .error s!"unique_protocol seq {seq} hid {obs.hid}: latch_ready mismatch: expected {obs.latchReady}, got {actualLatch}"
      else if actualPlan != obs.planReady then
        .error s!"unique_protocol seq {seq} hid {obs.hid}: plan_ready mismatch: expected {obs.planReady}, got {actualPlan}"
      else
        checkUniqueHandleObs seq sys rest

private def verifyUniqueProtocolLines :
    List String → Nat → Option UniqueSystem → Except String Nat
  | [], stepCount, _ =>
      if stepCount == 0 then
        .error "unique_protocol trace contains zero steps"
      else
        .ok stepCount
  | line :: rest, seqIdx, curOpt => do
      let j ← parseJson line
      match ← reqStr j "kind" with
      | "init" =>
          let initialMarker ← optNat j "initial_marker"
          let rawHandles ← reqField j "handles" >>= asArr
          let specs ← decodeList decodeUniqueHandleSpec rawHandles
          let sys := UniqueSystem.init
            (fun hid => match lookupHandleSpec specs hid with | some s => s.schemaSig | none => none)
            (fun hid => match lookupHandleSpec specs hid with | some s => s.connId | none => 0)
            (fun hid => match lookupHandleSpec specs hid with | some s => s.unsupported | none => false)
            initialMarker
          verifyUniqueProtocolLines rest seqIdx (some sys)
      | "step" =>
          match curOpt with
          | none => .error s!"unique_protocol step {seqIdx}: missing prior `init` record"
          | some cur =>
              let seq ← reqNat j "seq"
              if seq != seqIdx then
                .error s!"unique_protocol seq mismatch: expected {seqIdx}, got {seq}"
              else
                let ev ← reqField j "event" >>= decodeUniqueEvent
                let expectedOk ← reqBool j "ok"
                let expectedGen ← reqNat j "committed_gen"
                let expectedCommitted ← optNat j "committed_marker"
                let expectedOwner ← optNat j "tx_owner"
                let expectedMod ← reqBool j "tx_modified_marker"
                let expectedOwnerMarker ← optNat j "owner_marker"
                let rawObs ← reqField j "handles" >>= asArr
                let obsList ← decodeList decodeUniqueHandleObs rawObs
                let (actualSys, actualOk) := stepUnique cur ev
                if actualSys.committedGen < 1 then
                  .error s!"unique_protocol seq {seq}: committedGen < 1"
                else if actualOk != expectedOk then
                  .error s!"unique_protocol seq {seq}: ok mismatch: expected {expectedOk}, got {actualOk}"
                else if actualSys.committedGen != expectedGen then
                  .error s!"unique_protocol seq {seq}: committed_gen mismatch: expected {expectedGen}, got {actualSys.committedGen}"
                else if actualSys.committedMarker != expectedCommitted then
                  .error s!"unique_protocol seq {seq}: committed_marker mismatch: expected {reprStr expectedCommitted}, got {reprStr actualSys.committedMarker}"
                else if actualSys.txOwner != expectedOwner then
                  .error s!"unique_protocol seq {seq}: tx_owner mismatch: expected {reprStr expectedOwner}, got {reprStr actualSys.txOwner}"
                else if actualSys.txModifiedMarker != expectedMod then
                  .error s!"unique_protocol seq {seq}: tx_modified_marker mismatch: expected {expectedMod}, got {actualSys.txModifiedMarker}"
                else if actualSys.ownerMarker != expectedOwnerMarker then
                  .error s!"unique_protocol seq {seq}: owner_marker mismatch: expected {reprStr expectedOwnerMarker}, got {reprStr actualSys.ownerMarker}"
                else
                  checkUniqueHandleObs seq actualSys obsList
                  verifyUniqueProtocolLines rest (seqIdx + 1) (some actualSys)
      | other => .error s!"unique_protocol seq {seqIdx}: unexpected kind `{other}`"

private def decodeFraming (j : Json) : Except String Framing := do
  match ← asStr j with
  | "None" => .ok .none
  | "Begin" => .ok .begin
  | "Continue" => .ok .cont
  | "Commit" => .ok .commit
  | other => .error s!"unknown Framing `{other}`"

private def decodeFoundBatch (j : Json) : Except String FoundBatch := do
  let lsn ← reqNat j "lsn"
  let prevLsn ← reqNat j "prev_lsn"
  let inPrefix ← reqBool j "in_prefix"
  let blobsValid ← reqBool j "blobs_valid"
  let framing ← reqField j "framing" >>= decodeFraming
  let hasUserRecords ← reqBool j "has_user_records"
  return { lsn, prevLsn, inPrefix, blobsValid, framing, hasUserRecords }

private def verifyWalChainCases : List String → Nat → Except String Nat
  | [], count =>
      if count == 0 then
        .error "wal_chain trace contains zero cases"
      else
        .ok count
  | line :: rest, idx => do
      let j ← parseJson line
      let kind ← reqStr j "kind"
      if kind != "case" then
        .error s!"wal_chain seq {idx}: expected kind=\"case\", got `{kind}`"
      else
        let seq ← reqNat j "seq"
        if seq != idx then
          .error s!"wal_chain seq mismatch: expected {idx}, got {seq}"
        else
          let cp ← reqNat j "checkpoint_lsn"
          let rawChain ← reqField j "chain" >>= asArr
          let chain ← decodeList decodeFoundBatch rawChain
          let expectedValid ← reqNat j "valid"
          let expectedCut ← reqField j "cut" >>= decodeCut
          let rawComplete ← reqField j "complete_lsns" >>= asArr
          let expectedComplete ← decodeList asNat rawComplete
          let actualWalk := AydbFormal.WalRecovery.walkChain chain cp
          let actualComplete :=
            (AydbFormal.WalRecovery.completeTransactions (chain.take actualWalk.valid)).map
              (fun b => b.lsn)
          if actualWalk.valid != expectedValid then
            .error s!"wal_chain seq {seq}: valid mismatch: expected {expectedValid}, got {actualWalk.valid}"
          else if actualWalk.cut != expectedCut then
            .error s!"wal_chain seq {seq}: cut mismatch: expected {reprStr expectedCut}, got {reprStr actualWalk.cut}"
          else if actualComplete != expectedComplete then
            .error s!"wal_chain seq {seq}: complete_lsns mismatch: expected {reprStr expectedComplete}, got {reprStr actualComplete}"
          else
            verifyWalChainCases rest (idx + 1)

private def decodeNameEntry (j : Json) : Except String (Nat × String) := do
  let xs ← asArr j
  match xs with
  | [a, b] =>
      let tid ← asNat a
      let name ← asStr b
      .ok (tid, name)
  | _ => .error "expected 2-element [tid, name] array for catalog name entry"

private def decodeSalvageRecord (j : Json) : Except String SalvageRecord := do
  let tag ← reqStr j "tag"
  match tag with
  | "Catalog" =>
      let name ← reqStr j "name"
      let putTid ← optNat j "put_tid"
      .ok (.catalog name putTid)
  | "Primary" =>
      let tableId ← reqNat j "table_id"
      .ok (.primary tableId)
  | "BlobBad" => .ok .blobBad
  | other => .error s!"unknown SalvageRecord tag `{other}`"

private def decodeEmittedSalvagedOp (j : Json) : Except String EmittedSalvagedOp := do
  let lsn ← reqNat j "lsn"
  let tableId ← reqNat j "table_id"
  let tableName ← reqStr j "table_name"
  return { lsn, tableId, tableName }

private def verifyWalSalvageLines :
    List String → Nat → Option (List (Nat × String)) → Except String Nat
  | [], stepCount, _ =>
      if stepCount == 0 then
        .error "wal_salvage trace contains zero steps"
      else
        .ok stepCount
  | line :: rest, seqIdx, namesOpt => do
      let j ← parseJson line
      match ← reqStr j "kind" with
      | "init" =>
          let rawNames ← reqField j "names" >>= asArr
          let names ← decodeList decodeNameEntry rawNames
          verifyWalSalvageLines rest seqIdx (some names)
      | "step" =>
          match namesOpt with
          | none => .error s!"wal_salvage step {seqIdx}: missing prior `init` record"
          | some curNames =>
              let seq ← reqNat j "seq"
              if seq != seqIdx then
                .error s!"wal_salvage seq mismatch: expected {seqIdx}, got {seq}"
              else
                let txLsn ← reqNat j "tx_lsn"
                let rawRecs ← reqField j "records" >>= asArr
                let recs ← decodeList decodeSalvageRecord rawRecs
                let rawRem ← reqField j "remaining_names" >>= asArr
                let expectedRem ← decodeList decodeNameEntry rawRem
                let rawEmitted ← reqField j "emitted" >>= asArr
                let expectedEmitted ← decodeList decodeEmittedSalvagedOp rawEmitted
                let (actualRem, actualEmitted) :=
                  AydbFormal.WalRecovery.processTxRecords txLsn recs curNames [] false
                if actualRem != expectedRem then
                  .error s!"wal_salvage seq {seq}: remaining_names mismatch: expected {reprStr expectedRem}, got {reprStr actualRem}"
                else if actualEmitted != expectedEmitted then
                  .error s!"wal_salvage seq {seq}: emitted mismatch: expected {reprStr expectedEmitted}, got {reprStr actualEmitted}"
                else
                  verifyWalSalvageLines rest (seqIdx + 1) (some actualRem)
      | other => .error s!"wal_salvage seq {seqIdx}: unexpected kind `{other}`"

private def verifyTraceContents (contents : String) : Except String (String × Nat) := do
  let lines := filterNonBlank (contents.splitOn "\n")
  match lines with
  | [] => .error "trace file is empty"
  | headerLine :: body =>
      let hdr ← parseJson headerLine
      let kind ← reqStr hdr "kind"
      if kind != "header" then
        .error s!"line 1 must be a header record, got kind=`{kind}`"
      else
        let schema ← reqNat hdr "schema"
        if schema != 1 then
          .error s!"unsupported schema version {schema} (expected 1)"
        else
          let fsm ← reqStr hdr "fsm"
          match fsm with
          | "tx_fsm" =>
              let n ← verifyTxFsmSteps body 0 none
              .ok (fsm, n)
          | "wal_links" =>
              let n ← verifyWalLinksLines body 0 none
              .ok (fsm, n)
          | "wal_judge" =>
              let n ← verifyWalJudgeCases body 0
              .ok (fsm, n)
          | "wal_chain" =>
              let n ← verifyWalChainCases body 0
              .ok (fsm, n)
          | "wal_salvage" =>
              let n ← verifyWalSalvageLines body 0 none
              .ok (fsm, n)
          | "unique_protocol" =>
              let n ← verifyUniqueProtocolLines body 0 none
              .ok (fsm, n)
          | other => .error s!"unsupported fsm `{other}`"

private def verifyFiles : List String → IO UInt32
  | [] => return 0
  | path :: rest => do
      let contents ← IO.FS.readFile ⟨path⟩
      match verifyTraceContents contents with
      | .ok (fsm, count) =>
          IO.println s!"TRACE_OK {path} ({fsm}, {count} entries)"
          verifyFiles rest
      | .error msg =>
          IO.eprintln s!"TRACE_FAIL {path}: {msg}"
          return 1

end AydbFormal.TraceCheck

def main (args : List String) : IO UInt32 := do
  if args.isEmpty then
    IO.eprintln "usage: aydb-trace-check <trace.ndjson> [<trace2.ndjson> ...]"
    return 1
  AydbFormal.TraceCheck.verifyFiles args
