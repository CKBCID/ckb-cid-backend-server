# How the CID backend modules work together

[English SRT](backend-flow.en.srt) · [中文字幕](backend-flow.zh.srt) · [Architecture diagram](../../README.md#architecture)

How can one backend serve apps with different rules? The daemon connects to
CKB. The core schedules batches and tracks transactions. Each app supplies
a Process contract that decides how to handle its Intentions.

https://github.com/user-attachments/assets/85edb17a-6357-4416-9649-a08259fb6172

The first six chapters explain how the modules cooperate. The last three
apply those roles to a Spore blind box. The video runs for 2 minutes and
31 seconds at 1080p with AI-generated English narration. English and
Simplified Chinese captions are visible with the sound off. The MP4 also
contains two selectable text tracks. Leave player subtitles off to avoid
duplicate captions.

## Follow the code

| Time | Question | Entry points |
| --- | --- | --- |
| 00:00 | What belongs to the daemon, the core and the application? | [main.rs](../../crates/cid-backend-daemon/src/main.rs) and [core](../../crates/cid-backend-core/src/lib.rs) |
| 00:15 | How can two workers run at the same time? | [Registry](../../crates/cid-backend-core/src/registry.rs), [DigestLoop](../../crates/cid-backend-core/src/digest_loop.rs) and [WorkerPool](../../crates/cid-backend-core/src/workers.rs) |
| 00:30 | Which data comes from the indexer, and what does the node check? | [CkbRpc](../../crates/cid-backend-daemon/src/ckb_rpc.rs), [scanner](../../crates/cid-backend-core/src/scan.rs) and [state resolver](../../crates/cid-backend-core/src/process.rs) |
| 00:47 | Why do the loop and the worker both call the Process? | [EmbeddedSsri](../../crates/cid-backend-core/src/ssri.rs) and [batch execution](../../crates/cid-backend-core/src/process_batch.rs) |
| 01:06 | What must the worker check before submission? | [Transaction checks](../../crates/cid-backend-core/src/assemble.rs) and [node preflight](../../crates/cid-backend-core/src/submit.rs) |
| 01:15 | What is still pending after a worker reports back? | [reconcile_pending](../../crates/cid-backend-core/src/digest_loop.rs) |
| 01:26 | What does the buyer sign in the wallet? | [Intention payload](https://github.com/CKBCID/cid-spore-blindbox/blob/ef77db9d5fb00a9aaa67f13ee12fd23bd8b9470e/crates/cid-spore-blindbox-policy/src/lib.rs#L288-L308) |
| 01:48 | How does the worker find the right box and prepare settlement? | [Scanner](../../crates/cid-backend-core/src/scan.rs), [live queries](../../crates/cid-backend-core/src/host_query.rs) and [assembly](https://github.com/CKBCID/cid-spore-blindbox/blob/ef77db9d5fb00a9aaa67f13ee12fd23bd8b9470e/contracts/cid_spore_blindbox_process/src/ssri.rs#L127-L216) |
| 02:13 | Why can the wallet display the Spore without a second signature? | [Output checks](https://github.com/CKBCID/cid-spore-blindbox/blob/ef77db9d5fb00a9aaa67f13ee12fd23bd8b9470e/contracts/cid_spore_blindbox_process/src/verify.rs#L440-L568) and [transfer test](https://github.com/CKBCID/cid-spore-blindbox/blob/ef77db9d5fb00a9aaa67f13ee12fd23bd8b9470e/tests/src/lib.rs#L483-L524) |

The chapters group calls by responsibility. In a [running round](../../README.md#one-round-for-a-registered-process),
the loop asks for a plan **before** scanning. It can dispatch a batch to
a second worker while the first is busy. It collects the batch reports
during that tick, then checks pending hashes on later ticks. The animation
compresses the wait for the [configured example depth](../../examples/cid.network.toml.example)
of 24 confirmations. The commit block counts as confirmation one.

## The Spore example

Watch the last three chapters on their own (64 sec).

https://github.com/user-attachments/assets/1b117297-e48c-48ff-b523-8ae2fdef87f3

**Two transactions, one signature from the buyer.** Follow the gold cell
and the same abbreviated recipient address from the wallet to CKB and back.
The wallet screens and address are illustrative.

1. **The buyer creates an Intention.** In the app, choose Box 2 from the
   pre-minted inventory and enter a wallet address. The app identifies the
   blind box Process and encodes the box’s OutPoint and the recipient in
   the payload. Review the 600 CKB price for this box, then sign in the
   wallet. The wallet broadcasts **Tx 1 to CKB**. Once committed, its
   Intention cell holds the funds on chain.
2. **The backend submits settlement.** The scanner reads live cells through
   the indexer and matches `process_type_hash` to a registered Process.
   `DigestLoop` dispatches a batch to that Process’s worker. The example
   handles one box at a time. During assembly the worker runs the Process
   locally. It queries the exact inventory cell and checks the price. If
   the box is already spent, assembly stops and the Intention remains live.
   On success the worker checks the proposal, asks the node to preflight it
   and submits **Tx 2**.
3. **The wallet shows the item.** CKB verifies the spend of the Intention,
   inventory Spore and current Process state. In the same transaction, the
   treasury receives 600 CKB and the Process recreates its state with the
   fee deducted. The existing Spore keeps its ID, content and capacity.
   Its new output belongs to the recipient. A Spore-compatible wallet can
   show the item as soon as it syncs. No claim transaction is needed.

**Compatibility.** This is an illustration of the blind box rules. The
[example contract](https://github.com/CKBCID/cid-spore-blindbox/blob/ef77db9d5fb00a9aaa67f13ee12fd23bd8b9470e/contracts/cid_spore_blindbox_process/src/main.rs#L72-L76)
exports `batch`, `filter` and `assemble`. To run it with this backend,
port the Process to the [current SSRI interface](../../crates/cid-backend-core/src/ssri.rs#L73-L115)
with `new_context`, `batch`, `handle` and `assemble`.

## Edit and render

Use Node.js 22, npm, Chrome, FFmpeg with GIF and AAC support, and ffprobe.
For Chinese glyphs, install PingFang SC, Noto Sans CJK SC or Microsoft YaHei.
Run these commands from `docs/flow`. This directory has its own npm lockfile
and does not participate in Cargo builds.

```sh
npm ci
npm run check
npm run studio
```

[timeline.json](src/timeline.json) contains the lines, translations and
animation cues. The chapter `tag` selects a component
in [index.tsx](src/index.tsx). [schedule.tsx](src/schedule.tsx) covers the module map, workers, CKB and SSRI.
[settlement.tsx](src/settlement.tsx) covers submission and confirmation.
[spore.tsx](src/spore.tsx) follows the request through the app, backend and wallet.
All scenes share the [drawing and motion helpers](src/graphics.tsx).
The three boxes and the collectible are [original SVG components](src/artwork.tsx).

```sh
npm run render -- --draft
npm run render
```

The draft goes to `out/draft.mp4` at half resolution. The full render
writes a local 1080p MP4 and updates both SRT files and the preview GIF.
Git ignores MP4 files. To publish a new version, upload it as a GitHub
attachment and replace its standalone URL in this guide and in the
backend and contract READMEs.

Set `CHROME_PATH` to use an existing browser and `RENDER_WORKERS` to
limit parallelism.
[render.mjs](render.mjs) adds the audio cues, normalizes the mix and
embeds chapters and subtitles. After changing the visible captions,
render the picture again.

### Narration and timing

The [English narration](public/narration.m4a) uses the ElevenLabs Eric voice
with Eleven v4. The recording keeps its original speech rate, with extra
space for chapter changes and questions. Studio and the renderer play the
same file, so rendering requires no speech service or API key.

In [timeline.json](src/timeline.json), `start` is a caption’s absolute
time in the recording. `at` is its corresponding position on the scene’s
animation clock. Remotion interpolates between those points to keep the
picture in sync with the words.

To change the timing, edit the cue starts and run `npm run voice` to
rebuild [timing.json](src/timing.json). To use a new recording, update
the English and Chinese lines, mark each new start and run
`npm run voice -- /path/to/narration.wav` instead. [voice.mjs](voice.mjs)
processes the entire recording at its original speed and converts cue
times to frame numbers. Keep the first cue at zero and the starts in
strictly increasing order.

Run `npm run check` and `npm run render` after editing. The scene
transitions, on-screen captions, subtitle files and chapter markers all
use the same frame boundaries. Update the chapter table above if the
recording changes.
