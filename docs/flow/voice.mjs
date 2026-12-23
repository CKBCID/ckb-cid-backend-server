// Import a continuous take without trimming breaths or changing the speech rate.
// A bare "npm run voice" recalculates timing from the checked-in narration.
import { execFileSync } from 'node:child_process';
import { mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs';

const fps = 30;
const chapters = JSON.parse(readFileSync('src/timeline.json', 'utf8'));
const take = process.argv[2];
const audio = 'public/narration.m4a';
const path = take ? 'out/new-narration.m4a' : audio;
if (take) {
  mkdirSync('out', { recursive: true });
  execFileSync('ffmpeg', [
    '-y',
    '-v',
    'error',
    '-i',
    take,
    '-map',
    '0:a:0',
    '-map_chapters',
    '-1',
    '-af',
    'highpass=f=65,equalizer=f=2850:t=q:w=1.3:g=0.75,loudnorm=I=-16:TP=-2:LRA=7',
    '-ac',
    '1',
    '-ar',
    '48000',
    '-c:a',
    'aac',
    '-b:a',
    '160k',
    path,
  ]);
}

const duration = Number(
  execFileSync('ffprobe', [
    '-v',
    'error',
    '-select_streams',
    'a:0',
    '-show_entries',
    'stream=duration',
    '-of',
    'csv=p=0',
    path,
  ]),
);
const total = Math.round(duration * fps);
const frame = ({ start }) => Math.round(start * fps);
if (!(total > 0) || frame(chapters[0].cues[0]) !== 0) throw Error('Check narration and first cue.');
const timing = chapters.map(({ tag, seconds, cues }, i) => {
  const first = frame(cues[0]);
  const end = chapters[i + 1] ? frame(chapters[i + 1].cues[0]) : total;
  const starts = cues.map((cue) => frame(cue) - first);
  for (const [j, cue] of cues.entries()) {
    const next = cues[j + 1];
    if (
      !(frame(cue) < (next ? frame(next) : end) && cue.at < (next ? next.at : seconds)) ||
      (j === 0 && cue.at !== 0) ||
      !cue.en ||
      !cue.zh
    ) {
      throw Error(`Check timing and captions for ${tag}, line ${j + 1}`);
    }
  }
  console.log(tag, (first / fps).toFixed(2), 's');
  return { starts, frames: end - first };
});
if (take) renameSync(path, audio);
writeFileSync('src/timing.json', JSON.stringify({ fps, chapters: timing }, null, 2) + '\n');
console.log(total, 'frames');
