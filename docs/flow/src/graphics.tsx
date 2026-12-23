import React, { type ReactNode } from 'react';
import { Easing, interpolate, spring, useVideoConfig } from 'remotion';

export const ink = '#0b392d',
  deep = '#073226',
  green = '#087354',
  muted = '#41695b';
export const paper = '#f6f9f1',
  lime = '#c7f976',
  mint = '#d8f5dc',
  amber = '#ffc963';
export const code = 'Menlo, Consolas, monospace';
export const ramp = (t: number, start: number, duration = 0.55) =>
  interpolate(t, [start, start + duration], [0, 1], {
    extrapolateLeft: 'clamp',
    extrapolateRight: 'clamp',
    easing: Easing.bezier(0.32, 0, 0.18, 1),
  });

// Scene animation time follows the spoken beats even if a new recording changes their lengths.
export const SceneTime = React.createContext(0);
export const useTime = () => React.useContext(SceneTime);

type Group = { children: ReactNode; at?: number; dx?: number; dy?: number };
export function Enter({ children, at = 0, dx = 0, dy = 30 }: Group) {
  const { fps } = useVideoConfig();
  const f = (useTime() - at) * fps;
  if (f < 0) return null;
  const k = 1 - spring({ frame: f, fps, config: { damping: 19, stiffness: 155, mass: 0.95 } });
  return (
    <g opacity={ramp(f / fps, 0, 0.28)} transform={`translate(${dx * k} ${dy * k})`}>
      {children}
    </g>
  );
}

type TextProps = {
  x: number;
  y: number;
  children: ReactNode;
  size?: number;
  color?: string;
  weight?: number;
  center?: boolean;
  mono?: boolean;
  space?: number;
  end?: boolean;
};
export function T({
  x,
  y,
  children,
  size = 32,
  color = ink,
  weight = 630,
  center,
  end,
  mono,
  space,
}: TextProps) {
  return (
    <text
      x={x}
      y={y}
      fill={color}
      fontWeight={weight}
      fontSize={size}
      textAnchor={center ? 'middle' : end ? 'end' : 'start'}
      fontFamily={mono ? code : undefined}
      letterSpacing={space ?? (mono ? -0.8 : -size * 0.025)}
    >
      {children}
    </text>
  );
}

// A cell keeps the same facets while it moves from a scan result into the transaction.
export function Cell({
  x,
  y,
  r = 65,
  gold = false,
  pulse = 0,
}: {
  x: number;
  y: number;
  r?: number;
  gold?: boolean;
  pulse?: number;
}) {
  const [light, mid, dark] = gold ? ['#ffe9ae', amber, '#e39122'] : ['#edffc6', lime, '#63be77'];
  return (
    <g transform={`translate(${x} ${y}) scale(${r / 100})`}>
      <path d="M0 68 94 116 0 164 -94 116Z" fill={ink} opacity=".14" />
      <g transform={`translate(0 ${pulse - 6})`}>
        <path d="M0 -102 96 -53 0 -4 -96 -53Z" fill={light} />
        <path d="M-96 -53 0 -4V108L-96 58Z" fill={mid} />
        <path d="M96 -53 0 -4V108L96 58Z" fill={dark} />
        <path
          d="M0 -102 96 -53V58L0 108 -96 58V-53Z M-96 -53 0 -4 96 -53M0 -4V108"
          fill="none"
          stroke={ink}
          strokeLinejoin="round"
          strokeWidth="4"
        />
        <path d="M-34 -53 0 -70 34 -53 0 -36Z" fill={ink} />
        <path d="M-75 -13 -24 13M-75 5 -40 23" stroke={ink} strokeWidth="6" opacity=".64" />
      </g>
    </g>
  );
}

export function Check({ x, y, at, r = 22 }: { x: number; y: number; at: number; r?: number }) {
  const k = ramp(useTime(), at, 0.35);
  return (
    <g transform={`translate(${x} ${y}) scale(${(k * r) / 22})`}>
      <circle r="22" fill={lime} stroke={ink} strokeWidth="2" />
      <path
        d="M-10 0 -3 7 11 -8"
        fill="none"
        stroke={ink}
        strokeWidth="4"
        strokeLinecap="round"
        strokeLinejoin="round"
      />
    </g>
  );
}

export function Send({
  x,
  to,
  y,
  at,
  label,
  dark = false,
  duration = 0.75,
  gold = false,
}: {
  x: number;
  to: number;
  y: number;
  at: number;
  label?: string;
  dark?: boolean;
  duration?: number;
  gold?: boolean;
}) {
  const t = useTime(),
    p = ramp(t, at, duration),
    end = x + (to - x) * p;
  const c = dark ? lime : green,
    dir = x < to ? 1 : -1;
  return (
    <g opacity={ramp(t, at, 0.15)}>
      <path d={`M${x} ${y}H${to}`} stroke={c} strokeWidth="3" opacity=".3" strokeDasharray="7 10" />
      <path d={`M${x} ${y}H${end}`} stroke={c} strokeWidth="4" />
      <path d="M-17 -10 0 0 -17 10Z" fill={c} transform={`translate(${end} ${y}) scale(${dir},1)`} />
      {label && (
        <T x={(x + to) / 2} y={y - 22} size={26} center mono color={dark ? paper : ink}>
          {label}
        </T>
      )}
      {p > 0 && p < 1 && <Cell x={end} y={y} r={23 * Math.sin(Math.PI * p)} gold={gold} />}
    </g>
  );
}

export function Panel({
  x,
  y,
  w,
  h,
  fill = 'white',
  stroke = '#9ac9ae',
  radius = 24,
}: {
  x: number;
  y: number;
  w: number;
  h: number;
  fill?: string;
  stroke?: string;
  radius?: number;
}) {
  return <rect x={x} y={y} width={w} height={h} rx={radius} fill={fill} stroke={stroke} strokeWidth="2.5" />;
}

export function Heading({ title, source, dark = false }: { title: string; source: string; dark?: boolean }) {
  return (
    <Enter at={-0.45} dy={20}>
      <T x={80} y={166} color={dark ? paper : ink} size={62} weight={770}>
        {title}
      </T>
      <T x={83} y={214} size={26} color={dark ? '#a4d5bd' : green} mono>
        {source}
      </T>
    </Enter>
  );
}

// Module symbols recur in the architecture and in the application example.
const glyphs = {
  daemon: 'M-20 -19H20V-4H-20ZM-20 4H20V19H-20ZM-13 -12h3M-13 12h3',
  loop: 'M-20 -4A20 20 0 0 1 15 -13L20 -6M20 -18V-6H8M20 4A20 20 0 0 1 -15 13L-20 6M-20 18V6H-8',
  worker:
    'M-16 -16H16V16H-16ZM-7 -7H7V7H-7ZM-7 -22V-16M7 -22V-16M-7 22V16M7 22V16M-22 -7H-16M-22 7H-16M22 -7H16M22 7H16',
  contract: 'M-11 -11L-23 0L-11 11M11 -11L23 0L11 11M5 -19L-5 19',
  scan: 'M9 9L21 21M11 -4A15 15 0 1 1 -19 -4A15 15 0 1 1 11 -4',
  chain: 'M-20 -11L0 -21L20 -11V11L0 21L-20 11ZM-20 -11L0 0L20 -11M0 0V21',
  doc: 'M-15 -20H6L16 -10V20H-15ZM6 -20V-9H16M-7 0H8M-7 9H3',
  bank: 'M-21 -8L0 -21L21 -8ZM-16 -2V12M-5 -2V12M5 -2V12M16 -2V12M-21 19H21',
  user: 'M9 -10A9 9 0 1 1 -9 -10A9 9 0 1 1 9 -10M-17 19A17 15 0 0 1 17 19Z',
};
export type SymbolName = keyof typeof glyphs;
export function Icon({
  name,
  x,
  y,
  color = ink,
  scale = 1,
}: {
  name: SymbolName;
  x: number;
  y: number;
  color?: string;
  scale?: number;
}) {
  return (
    <path
      transform={`translate(${x} ${y}) scale(${scale})`}
      d={glyphs[name]}
      stroke={color}
      fill="none"
      strokeWidth={3.5}
      strokeLinecap="round"
      strokeLinejoin="round"
    />
  );
}

export function Badge({
  x,
  y,
  text,
  fill = mint,
  color = ink,
  w,
  size = 24,
}: {
  x: number;
  y: number;
  text: string;
  fill?: string;
  color?: string;
  w: number;
  size?: number;
}) {
  return (
    <g>
      <rect x={x - w / 2} y={y - 23} width={w} height={46} rx={23} fill={fill} />
      <T x={x} y={y + size * 0.34} size={size} color={color} mono center>
        {text}
      </T>
    </g>
  );
}

// A packet follows the same bend as its connector, including the return routes.
type Point = [number, number];
export function Route({
  points,
  at,
  duration = 1,
  color = green,
  opacity = 1,
  dashed = false,
}: {
  points: Point[];
  at: number;
  duration?: number;
  color?: string;
  opacity?: number;
  dashed?: boolean;
}) {
  const t = useTime();
  const segments = points.slice(1).map(([x, y], i) => Math.hypot(x - points[i][0], y - points[i][1]));
  const length = segments.reduce((a, b) => a + b, 0);
  const p = Math.max(0, Math.min(1, (t - at) / duration));
  let left = length * p;
  let i = 0;
  while (i < segments.length - 1 && left > segments[i]) {
    left -= segments[i++];
  }
  const [x, y] = points[i],
    [u, v] = points[i + 1];
  const angle = Math.atan2(v - y, u - x);
  return (
    <g opacity={opacity * ramp(t, at, 0.18)}>
      <polyline
        points={points.map((p) => p.join(',')).join(' ')}
        stroke={color}
        strokeLinejoin="round"
        strokeWidth="4"
        fill="none"
        opacity={0.28 + 0.72 * p}
        strokeDasharray={dashed ? '9 9' : undefined}
      />
      <g
        transform={`translate(${x + left * Math.cos(angle)} ${y + left * Math.sin(angle)}) rotate(${(angle * 180) / Math.PI})`}
      >
        {p < 1 ? (
          <circle r={10} fill={color} stroke={paper} strokeWidth={2} />
        ) : (
          <path d="M-16 -10L0 0L-16 10Z" fill={color} />
        )}
      </g>
    </g>
  );
}
