# How the CID backend modules work together

[English SRT](backend-flow.en.srt) · [中文字幕](backend-flow.zh.srt) · [Architecture diagram](../../README.md#architecture)

How can one backend serve apps with different rules? The daemon connects to
CKB. The core schedules batches and tracks transactions. Each app supplies
a Process contract that decides how to handle its Intentions.

https://github.com/user-attachments/assets/85edb17a-6357-4416-9649-a08259fb6172

The first six chapters cover the backend modules. A worked example begins
at 01:27 and runs to the end of the full 2 min 31 sec video. The video
has AI-generated English narration and visible English and Simplified
Chinese captions. Leave player subtitles off to avoid duplicating them.

## Follow the code

| Time | Question | Entry points |
| --- | --- | --- |
| 00:00 | What belongs to the daemon, the core and the application? | [main.rs](../../crates/cid-backend-daemon/src/main.rs) and [core](../../crates/cid-backend-core/src/lib.rs) |
| 00:15 | How can two workers run at the same time? | [Registry](../../crates/cid-backend-core/src/registry.rs), [DigestLoop](../../crates/cid-backend-core/src/digest_loop.rs) and [WorkerPool](../../crates/cid-backend-core/src/workers.rs) |
| 00:30 | Which data comes from the indexer, and what does the node check? | [CkbRpc](../../crates/cid-backend-daemon/src/ckb_rpc.rs), [scanner](../../crates/cid-backend-core/src/scan.rs) and [state resolver](../../crates/cid-backend-core/src/process.rs) |
| 00:47 | Why do the loop and the worker both call the Process? | [EmbeddedSsri](../../crates/cid-backend-core/src/ssri.rs) and [batch execution](../../crates/cid-backend-core/src/process_batch.rs) |
| 01:06 | What must the worker check before submission? | [Transaction checks](../../crates/cid-backend-core/src/assemble.rs) and [node preflight](../../crates/cid-backend-core/src/submit.rs) |
| 01:15 | What is still pending after a worker reports back? | [reconcile_pending](../../crates/cid-backend-core/src/digest_loop.rs) |

The chapters group calls by responsibility. In a [running round](../../README.md#one-round-for-a-registered-process),
the loop asks for a plan **before** scanning. It can dispatch a batch to
a second worker while the first is busy. It collects the batch reports
during that tick, then checks pending hashes on later ticks. The animation
compresses the wait for the [configured example depth](../../examples/cid.network.toml.example)
of 24 confirmations. The commit block counts as confirmation one.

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
All scenes share the [drawing and motion helpers](src/graphics.tsx).

```sh
npm run render -- --draft
npm run render
```

The draft goes to `out/draft.mp4` at half resolution. The full render
writes a local 1080p MP4 and updates both SRT files and the preview GIF.
Git ignores MP4 files. To publish a new version, upload it as a GitHub
attachment and replace its standalone URL in this guide and in the
[backend README](../../README.md).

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
