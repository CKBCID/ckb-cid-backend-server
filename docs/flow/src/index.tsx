import {
  AbsoluteFill,
  Audio,
  Composition,
  interpolate,
  registerRoot,
  Sequence,
  staticFile,
  useCurrentFrame,
} from 'remotion';
import chapters from './timeline.json';
import timing from './timing.json';
import { Overview, Workers, Chain, SSRI } from './schedule';
import { Submit, Feedback } from './settlement';
import { Request, Worker, Reveal } from './spore';
import { Heading, T, green, ink, lime, paper, ramp, SceneTime } from './graphics';

const { fps, chapters: timings } = timing;
const scenes = { Overview, Workers, Chain, SSRI, Submit, Feedback, Request, Worker, Reveal };
const firstExample = chapters.findIndex(({ tag }) => tag === 'Request');
const step = (1440 - 16 + 9) / chapters.length;
const starts = timings.map((_, i) => timings.slice(0, i).reduce((a, c) => a + c.frames, 0));
const frames = starts.at(-1)! + timings.at(-1)!.frames;
if (
  chapters.length !== timings.length ||
  chapters.some((c, i) => c.cues.length !== timings[i].starts.length)
) {
  throw new Error('Narration and scene counts disagree. Run npm run voice to refresh frame timings.');
}

function Chapter({ index }: { index: number }) {
  const frame = useCurrentFrame();
  const { tag, title, source, cues, seconds: length } = chapters[index];
  const timing = timings[index];
  const t = interpolate(frame, [...timing.starts, timing.frames], [...cues.map((c) => c.at), length]);
  const Scene = scenes[tag as keyof typeof scenes];
  const dark = ['Overview', 'SSRI', 'Reveal'].includes(tag);
  const color = dark ? paper : ink;
  const accent = dark ? lime : green;
  const cue = cues[timing.starts.filter((start) => start <= frame).length - 1];
  const fade = index === chapters.length - 1 ? 1 : 1 - ramp(t, length - 0.27, 0.27);
  return (
    <SceneTime.Provider value={t}>
      {/* Remount the diagram on seek so parallel render tabs cannot reuse stale SVG layers. */}
      <svg
        key={frame}
        viewBox="0 0 1600 900"
        width="100%"
        height="100%"
        fontFamily="-apple-system, BlinkMacSystemFont, Arial, sans-serif"
      >
        <defs>
          <pattern id="grid" patternUnits="userSpaceOnUse" width="34" height="34">
            <circle cx="10" cy="10" r="1.45" fill={color} opacity=".092" />
          </pattern>
        </defs>
        <rect width="1600" height="900" fill={dark ? ink : paper} />
        <rect width="1600" height="900" fill="url(#grid)" />
        <g transform="translate(80 29) scale(.94)">
          <path fill={color} d="M24 0 47 12 24 24 1 12ZM1 19l23 12 23-12v9L24 40 1 28Z" />
          <path fill={dark ? ink : lime} d="M24 8 32 12 24 16 16 12Z" />
        </g>
        <T x={141} y={61} size={33} color={color} weight={770}>
          CID backend
        </T>
        <T
          x={1518}
          y={59}
          size={26}
          end
          color={accent}
          mono
        >{`${index < firstExample ? 'ARCHITECTURE' : 'SPORE EXAMPLE'}   /   ${String(index + 1).padStart(2, '0')}   ${tag.toUpperCase()}`}</T>
        <path d="M80 88H1520" stroke={color} opacity=".23" strokeWidth={2} />
        <g opacity={fade}>
          <Heading title={title} source={source} dark={dark} />
          <Scene />
        </g>
        <T x={800} y={774} size={33} color={color} weight={630} center>
          {cue.en}
        </T>
        <g fontFamily="PingFang SC, Noto Sans CJK SC, Microsoft YaHei, sans-serif">
          <T x={800} y={821} size={31} color={dark ? '#cae9d6' : '#205d4a'} weight={500} center>
            {cue.zh}
          </T>
        </g>
        {chapters.map(({ tag }, i) => (
          <g key={tag}>
            <rect
              x={80 + i * step + (i >= firstExample ? 16 : 0)}
              y={849}
              width={step - 9}
              height={7}
              rx="3"
              fill={dark ? '#396352' : '#c3d9cb'}
            />
            <rect
              x={80 + i * step + (i >= firstExample ? 16 : 0)}
              y={849}
              width={(step - 9) * (index > i ? 1 : index === i ? frame / timing.frames : 0)}
              height={7}
              rx="3"
              fill={i >= firstExample ? (dark ? '#ffc963' : '#c97412') : accent}
            />
          </g>
        ))}
      </svg>
    </SceneTime.Provider>
  );
}

function Film() {
  return (
    <AbsoluteFill>
      <Audio src={staticFile('narration.m4a')} />
      {chapters.map((c, i) => (
        <Sequence key={c.tag} name={c.tag} from={starts[i]} durationInFrames={timings[i].frames}>
          <Chapter index={i} />
        </Sequence>
      ))}
    </AbsoluteFill>
  );
}

function Root() {
  return (
    <Composition
      id="BackendFlow"
      durationInFrames={frames}
      width={1920}
      height={1080}
      component={Film}
      fps={fps}
    />
  );
}
registerRoot(Root);
