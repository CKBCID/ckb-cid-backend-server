// Render a silent picture. Mix the same recording as Studio with quiet chapter cues.
import { execFileSync } from 'node:child_process';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';

const chapters = JSON.parse(readFileSync('src/timeline.json', 'utf8'));
const { fps, chapters: timing } = JSON.parse(readFileSync('src/timing.json', 'utf8'));
const preview = process.argv.includes('--draft');
const name = preview ? 'out/draft' : 'backend-flow';
const picture = preview ? 'out/draft-video.mp4' : 'out/video.mp4';
const browser = process.env.CHROME_PATH;
const run = (exe, args) => execFileSync(exe, args, { stdio: 'inherit' });
const ffmpeg = (...args) => run('ffmpeg', ['-loglevel', 'error', '-y', ...args]);
mkdirSync('out', { recursive: true });

if (!process.argv.includes('--mux-only')) {
  run('remotion', [
    'render',
    'src/index.tsx',
    'BackendFlow',
    picture,
    '--image-format=png',
    '--muted',
    '--crf=18',
    '--overwrite',
    '--concurrency=' + (process.env.RENDER_WORKERS || '4'),
    ...(browser ? ['--browser-executable=' + browser] : []),
    ...(preview ? ['--scale=0.5'] : []),
  ]);
}
if (!existsSync(picture)) throw new Error('Missing ' + picture);

const stamp = (frame) =>
  new Date(Math.round((frame * 1000) / fps)).toISOString().slice(11, 23).replace('.', ',');
let frame = 0,
  meta = ';FFMETADATA1\ntitle=CID backend | Module architecture and a Spore blind box\n';
const captions = { en: [], zh: [] },
  beats = [];
for (const [i, { title, tag, cues }] of chapters.entries()) {
  const { frames, starts } = timing[i];
  const end = frame + frames;
  meta += `[CHAPTER]\nTIMEBASE=1/${fps}\nSTART=${frame}\nEND=${end}\ntitle=${tag} | ${title}\n`;
  cues.forEach((cue, n) => {
    const start = frame + starts[n],
      stop = frame + (starts[n + 1] ?? frames);
    for (const lang of ['en', 'zh']) {
      const list = captions[lang];
      list.push(`${list.length + 1}\n${stamp(start)} --> ${stamp(stop)}\n${cue[lang]}\n`);
    }
    if (n === 0) beats.push({ time: start / fps, note: 392, gain: 0.025 });
  });
  frame = end;
}
const duration = frame / fps;
const probe = Number(
  execFileSync('ffprobe', [
    '-v',
    'error',
    '-select_streams',
    'v:0',
    '-show_entries',
    'stream=nb_frames',
    '-of',
    'csv=p=0',
    picture,
  ]),
);
if (probe !== frame) throw Error('Picture length differs from the narration. Re-render the composition.');
writeFileSync('out/chapters.txt', meta);
for (const lang of ['en', 'zh']) writeFileSync(name + '.' + lang + '.srt', captions[lang].join('\n'));

const hz = 48000;
const samples = new Float32Array(Math.round(duration * hz));
beats.push({ time: duration - 0.68, note: 783.99, gain: 0.036 });
for (const { time, note, gain } of beats) {
  const start = Math.round(time * hz);
  for (let j = 0; j < 0.37 * hz && start + j < samples.length; j++) {
    const t = j / hz,
      phase = 2 * Math.PI * note * t;
    const envelope = Math.min(t / 0.007, 1) * Math.exp(-20 * t) * Math.min(1, (0.37 - t) * 40);
    samples[start + j] += gain * envelope * (Math.sin(phase) + 0.18 * Math.sin(2.02 * phase));
  }
}
writeFileSync('out/cues.f32', Buffer.from(samples.buffer));
ffmpeg(
  '-i',
  picture,
  '-i',
  'public/narration.m4a',
  '-f',
  'f32le',
  '-ar',
  String(hz),
  '-ac',
  '1',
  '-i',
  'out/cues.f32',
  '-i',
  name + '.en.srt',
  '-i',
  name + '.zh.srt',
  '-f',
  'ffmetadata',
  '-i',
  'out/chapters.txt',
  '-filter_complex',
  // Catch brief peaks before normalizing. Compensate for lookahead to keep the voice on its frame.
  '[1:a][2:a]amix=inputs=2:duration=longest:normalize=0,aresample=192000,' +
    'alimiter=limit=0.45:level=false:latency=true:release=25,' +
    'loudnorm=I=-14:TP=-1.8:LRA=7,aresample=48000,atrim=duration=' +
    duration +
    '[mix]',
  '-map',
  '0:v',
  '-map',
  '[mix]',
  '-map',
  '3:s',
  '-map',
  '4:s',
  '-map_metadata',
  '5',
  '-map_chapters',
  '5',
  '-c:v',
  'copy',
  '-c:a',
  'aac',
  '-b:a',
  '144k',
  '-c:s',
  'mov_text',
  '-metadata:s:a:0',
  'language=eng',
  '-metadata:s:s:0',
  'language=eng',
  '-metadata:s:s:1',
  'language=zho',
  '-disposition:s:0',
  '0',
  '-disposition:s:1',
  '0',
  '-movflags',
  '+faststart',
  name + '.mp4',
);

if (!preview) {
  const i = chapters.findIndex((c) => c.tag === 'Workers');
  const from = timing.slice(0, i).reduce((n, c) => n + c.frames, 0) / fps;
  ffmpeg(
    '-ss',
    String(from + 0.24),
    '-i',
    picture,
    '-t',
    String(timing[i].frames / fps - 0.63),
    '-filter_complex',
    '[0:v]fps=12,scale=800:-1:flags=lanczos,split[a][b];[a]palettegen=max_colors=128[p];[b][p]paletteuse=dither=none',
    '-loop',
    '0',
    'preview.gif',
  );
}
