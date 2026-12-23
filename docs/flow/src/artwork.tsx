import { amber, green, ink, lime, paper } from './graphics';

// Both the label and the ribbon are painted in the local coordinates of a face.
const wrap = [
  ['#d6ffdd', '#8ee9b6', '#4fbb90'],
  ['#ffebae', amber, '#eb9131'],
  ['#eee6ff', '#c6b4ff', '#9076d4'],
];

function Glint({ x, y, r, color = '#fffbe1' }: { x: number; y: number; r: number; color?: string }) {
  return (
    <path
      d="M0 -11Q1 -1 9 0Q1 1 0 11Q-1 1 -9 0Q-1 -1 0 -11Z"
      transform={`translate(${x} ${y}) scale(${r / 11})`}
      fill={color}
    />
  );
}

export function Box({ variant = 1, open = 0 }: { variant?: number; open?: number }) {
  const [light, front, side] = wrap[variant] ?? wrap[1];
  const lift = Math.max(0, Math.min(1, open));
  const cover = Math.min(1, 1.65 * (1 - lift));
  return (
    <g strokeLinejoin="round" strokeLinecap="round">
      <path d="M-107 59 0 5 107 59 0 113Z" fill={ink} opacity=".18" />
      <path d="M-92 -39 0 -85 92 -39V48L0 94 -92 48Z" stroke={light} strokeWidth="7" fill={front} />
      <path d="M0 7 92 -39V48L0 94Z" fill={side} />
      <path d="M-92 -39 0 -85 92 -39 0 7Z" fill={light} />
      <path d="M-78 -39 0 -78 78 -39 0 0Z" fill={ink} />
      <path d="M-75 -39 0 -76V-2Z" fill={green} />
      <path d="M-55 -40 0 -66 55 -40 0 -12Z" fill={lime} opacity={0.12 + 0.34 * lift} />

      <g transform="matrix(1 .5 0 1 -92 -39)">
        <path d="M34 0H58V87H34Z" fill={green} />
        <path d="M38 0V87M54 0V87" stroke={lime} strokeWidth="2" />
        <path d="M6 12V80H20M72 80H86V12" stroke={light} strokeWidth="3" fill="none" />
        <circle cx="46" cy="46" r="30" fill={ink} stroke={light} strokeWidth="3" />
        <path d="M36 38C36 26 56 26 56 37C56 46 46 44 46 51" stroke={light} strokeWidth="7.5" fill="none" />
        <circle cx="46" cy="62" r="4.3" fill={light} />
      </g>
      <g transform="matrix(1 -.5 0 1 0 7)">
        <path d="M34 0H58V87H34Z" fill={ink} />
        <path d="M38 0V87M54 0V87" stroke={green} strokeWidth="2.5" />
        <Glint x={17} y={35} r={12} color={light} />
        <Glint x={75} y={56} r={14} color={light} />
        <Glint x={24} y={63} r={5} color={light} />
        <Glint x={66} y={29} r={6} color={light} />
      </g>
      <path d="M-92 -39 0 7 92 -39V-22L0 24 -92 -22Z" fill={ink} opacity={0.18 * cover} />
      <path
        d="M-92 -39 0 -85 92 -39V48L0 94 -92 48Z M-92 -39 0 7 92 -39M0 7V94"
        stroke={ink}
        strokeWidth="3.8"
        fill="none"
      />

      <g transform={`translate(0 ${-57 * lift}) rotate(${-12 * lift} 0 -56)`} opacity={cover}>
        <path d="M0 -107 102 -56V-36L0 15 -102 -36V-56Z" fill={light} stroke={light} strokeWidth="7" />
        <path d="M-102 -56 0 -5V15L-102 -36Z" fill={front} />
        <path d="M102 -56 0 -5V15L102 -36Z" fill={side} />
        <path d="M-95 -49 -5 -4" stroke={light} strokeWidth="3" />
        <path d="M-63 -75.5 39 -24.5V-4.5L63 -16.5V-36.5L-39 -87.5Z" fill={ink} />
        <path d="M63 -75.5 -39 -24.5V-4.5L-63 -16.5V-36.5L39 -87.5Z" fill={green} />
        <path d="M-51 -24V-30.5L51 -81.5M-51 -81.5 51 -30.5V-20" stroke={lime} strokeWidth="3" fill="none" />
        <path
          d="M0 -107 102 -56V-36L0 15 -102 -36V-56Z M-102 -56 0 -5 102 -56M0 -5V15"
          stroke={ink}
          strokeWidth="3.8"
          fill="none"
        />
        {/* A folded bow casts its shadow on the moving lid. */}
        <ellipse cx="0" cy="-54" rx="35" ry="10" fill={ink} opacity=".2" />
        <g transform="translate(0 -58) rotate(7)" stroke={ink} strokeWidth="3">
          {[-1, 1].map((direction) => (
            <g transform={`scale(${direction} 1)`} key={direction}>
              <path d="M0 0C16 -29 39 -28 37 -9Q34 4 0 3Z" fill={green} />
              <path d="M9 0Q29 -14 35 -7Q33 1 9 0Z" fill={ink} />
              <path d="M12 -10Q25 -24 32 -17" stroke={lime} strokeWidth="3" fill="none" />
            </g>
          ))}
          <rect x="-8" y="-11" width="16" height="17" rx="6" fill={lime} />
        </g>
      </g>
    </g>
  );
}

function Mushroom({ colors }: { colors: string[] }) {
  const [bright, cap, shade] = colors;
  return (
    <g>
      <path
        d="M-54 -9C-49 -19 -39 -18 -30 -35C-18 -61 15 -61 30 -35C40 -18 51 -16 54 -9C65 11 -65 14 -54 -9Z"
        stroke={ink}
        strokeWidth="4"
        fill={shade}
      />
      <path
        d="M-53 -10C-46 -16 -35 -24 -29 -35C-17 -58 13 -61 28 -35Q33 -25 44 -19C26 -5 -21 -4 -53 -10Z"
        fill={cap}
      />
      <path d="M-35 -28C-27 -33 -23 -52 -6 -52C12 -54 19 -47 24 -40Q-5 -46 -35 -28Z" fill={bright} />
      <path d="M-19 -37Q-13 -44 -3 -44" fill="none" stroke="#fffcdc" strokeWidth="4" />
      <ellipse cx="-22" cy="-23" rx="7.5" ry="5.5" transform="rotate(-19 -22 -23)" fill={bright} />
      <circle cx="3" cy="-31" r="4.2" fill={bright} />
      <ellipse cx="24" cy="-24" rx="6.5" ry="4.5" transform="rotate(23 24 -24)" fill={bright} />
      <ellipse cx="0" cy="-5" rx="53" ry="12" fill={bright} stroke={ink} strokeWidth="3" />
      {[-4, -3, -2, -1, 1, 2, 3, 4].map((i) => (
        <path
          key={i}
          d={`M${i * 3} -3 Q${i * 11} -5 ${i * 10} ${4 - 0.58 * i * i}`}
          fill="none"
          stroke={shade}
          strokeWidth="2.5"
          opacity=".75"
        />
      ))}
      <path
        d="M-12 -4C-6 22 -22 36 -20 49C-17 62 21 61 19 46C17 30 6 19 12 -4Q-1 -11 -12 -4Z"
        fill="#83eabd"
        stroke={ink}
        strokeWidth="3.5"
      />
      <path d="M-9 -2Q-11 25 -17 41C-18 52 -9 53 -1 51Q-7 35 4 -4Z" fill="#ffface" />
      <path d="M-10 0Q1 7 10 0L8 9Q0 13 -10 8Z" fill={green} opacity=".5" />
      <path d="M-17 18Q0 9 17 18Q13 29 0 23Q-13 28 -17 18Z" fill={bright} stroke={ink} strokeWidth="3" />
    </g>
  );
}

// The artwork's focal point is the largest cap. Smaller caps frame its stem.
export function Spore() {
  return (
    <g strokeLinejoin="round" strokeLinecap="round">
      <g fill={lime}>
        <circle r="86" opacity=".09" />
        <circle r="73" opacity=".14" />
      </g>
      <g fill={green} stroke={ink} strokeWidth="3">
        <path d="M-17 66Q-60 42 -55 8Q-12 15 -17 66Z" />
        <path d="M5 70Q60 27 35 -21Q9 -5 5 70Z" />
        <path d="M-12 73Q-78 81 -82 49Q-42 42 -12 73Z" fill={lime} />
        <path d="M12 72Q63 75 85 37Q45 27 12 72Z" fill={lime} />
      </g>
      <g transform="translate(-10 -9) rotate(-12) scale(1.16)">
        <Mushroom colors={['#ffea98', '#ff8063', '#c33c64']} />
      </g>
      <g transform="translate(50 17) rotate(22) scale(.68)">
        <Mushroom colors={['#e4ff86', '#2bdfbb', '#117684']} />
      </g>
      <g transform="translate(-53 35) rotate(-29) scale(.55)">
        <Mushroom colors={['#ffdfef', '#c994ff', '#7352be']} />
      </g>
      <path
        d="M-51 68Q-42 57 -30 64Q-37 47 -47 40Q-24 39 -14 57L2 36Q13 42 11 60Q24 43 36 46L29 60Q46 54 58 59Q0 104 -51 68Z"
        fill="#47c479"
        stroke={ink}
        strokeWidth="3.5"
      />
      <path d="M-22 70Q-20 65 -10 66L0 55L8 63L27 62Q15 80 -22 70Z" fill={lime} />
      <Glint x={-76} y={-24} r={12} color={lime} />
      <Glint x={36} y={-63} r={14} color={amber} />
      <Glint x={76} y={-25} r={7} color={paper} />
      <Glint x={-4} y={-6} r={10} />
      <circle cx="-51" cy="-65" r="4" fill="#ff9d70" />
      <circle cx="57" cy="-43" r="4.5" fill="#53e2c2" />
      <circle cx="-4" cy="-82" r="3.5" fill={amber} />
    </g>
  );
}
