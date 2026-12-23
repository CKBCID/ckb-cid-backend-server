import {
  Badge,
  Cell,
  Check,
  Enter,
  Icon,
  Panel,
  Route,
  Send,
  T,
  amber,
  deep,
  green,
  ink,
  lime,
  mint,
  muted,
  paper,
  ramp,
  useTime,
} from './graphics';

// Keep all three roles on screen while the voice moves from connections to
// coordination to the rules supplied by the app.
export function Overview() {
  const t = useTime();
  const modules = [
    {
      x: 80,
      w: 362,
      title: 'Daemon',
      icon: 'daemon',
      label: 'CKB access',
      a: 'Load registry',
      b: 'CkbRpc',
      fill: mint,
      start: 5.15,
    },
    {
      x: 610,
      w: 380,
      title: 'Core',
      icon: 'loop',
      label: 'Coordination',
      a: 'DigestLoop',
      b: 'WorkerPool',
      fill: lime,
      start: 9.95,
    },
    {
      x: 1158,
      w: 362,
      title: 'Process',
      icon: 'contract',
      label: 'App rules',
      a: 'Batch plan',
      b: 'Tx proposal',
      fill: amber,
      start: 12.95,
    },
  ] as const;
  return (
    <>
      {modules.map(({ x, w, title, icon, label, a, b, fill, start }, i) => {
        const focus = ramp(t, start, 0.35) * (1 - ramp(t, modules[i + 1]?.start ?? 20, 0.5));
        return (
          <Enter key={title} at={i * 0.14 - 0.5} dy={18}>
            <g transform={`translate(0 ${-9 * focus})`}>
              <rect x={x} y={266} rx={28} width={w} height={255} fill={fill} opacity={0.82 + 0.18 * focus} />
              <rect
                x={x + 6}
                y={272}
                width={w - 12}
                height={243}
                rx={22}
                fill="none"
                stroke={ink}
                strokeWidth={3}
                opacity={0.44 * focus}
              />
              <Icon name={icon} x={x + 53} y={326} />
              <T x={x + 98} y={340} size={45} weight={780}>
                {title}
              </T>
              <T x={x + 32} y={387} size={31} weight={540}>
                {label}
              </T>
              <path d={`M${x + 31} 409h${w - 62}`} stroke={ink} opacity={0.3} strokeWidth={2} />
              {[a, b].map((word, j) => (
                <g key={word}>
                  <circle cx={x + 39} cy={445 + 43 * j} r={5.5} fill={ink} />
                  <T x={x + 60} y={454 + 43 * j} mono size={26}>
                    {word}
                  </T>
                </g>
              ))}
            </g>
          </Enter>
        );
      })}
      <Enter at={0.75} dy={10}>
        <T x={526} y={339} size={25} center color={paper}>
          starts
        </T>
      </Enter>
      <Route
        at={1}
        points={[
          [442, 365],
          [610, 365],
        ]}
        color={lime}
      />
      <Route
        at={1.95}
        points={[
          [610, 443],
          [442, 443],
        ]}
        color={lime}
      />
      <Enter at={2.05}>
        <T x={526} y={485} size={25} center color={paper}>
          RPC calls
        </T>
      </Enter>
      <Route
        at={2.6}
        points={[
          [990, 365],
          [1158, 365],
        ]}
        color={amber}
      />
      <Enter at={2.4}>
        <T x={1074} y={339} size={25} center color={paper} mono>
          SSRI
        </T>
      </Enter>
      <Route
        at={3.75}
        points={[
          [1158, 443],
          [990, 443],
        ]}
        color={amber}
      />
      <Enter at={3.95}>
        <T x={1074} y={485} size={25} center color={paper}>
          returns
        </T>
      </Enter>
      <Enter at={-0.35} dy={12}>
        <Panel x={80} y={603} w={1440} h={99} fill={deep} stroke="#568b74" />
        <Icon name="chain" x={142} y={652} color={lime} />
        <T x={190} y={665} color={paper} size={37}>
          CKB blockchain
        </T>
        <T x={717} y={664} color={lime} size={28} mono>
          Indexer
        </T>
        <T x={942} y={664} color={paper} size={28}>
          •
        </T>
        <T x={1065} y={664} color={lime} size={28} mono>
          Node RPC
        </T>
      </Enter>
      <Route
        at={6.85}
        points={[
          [209, 516],
          [209, 602],
        ]}
        duration={0.72}
        color={lime}
      />
      <Route
        at={7.62}
        points={[
          [297, 603],
          [297, 517],
        ]}
        duration={0.72}
        color={lime}
      />
      <Enter at={7.85}>
        <T x={342} y={570} color={paper} size={25}>
          Read cells and submit transactions
        </T>
      </Enter>
      <Route
        at={10.28}
        points={[
          [442, 365],
          [610, 365],
        ]}
        duration={0.68}
        color={paper}
      />
      <Route
        at={11.13}
        points={[
          [610, 443],
          [442, 443],
        ]}
        duration={0.68}
        color={paper}
      />
      <Route
        at={14.2}
        points={[
          [990, 365],
          [1158, 365],
        ]}
        duration={1.05}
        color={paper}
      />
      <Route
        at={15.75}
        points={[
          [1158, 443],
          [990, 443],
        ]}
        duration={1.05}
        color={paper}
      />
    </>
  );
}

function WorkerLane({ i }: { i: number }) {
  const t = useTime();
  const y = 260 + 226 * i,
    at = i ? 11 : 7;
  const grow = Math.min(1, Math.max(0, (t - at - 1.15) / (i ? 5 : 8)));
  const cursor = ramp(t, 15.56 + i * 0.96);
  const track = i ? amber : lime;
  const name = i ? 'B' : 'A';
  return (
    <>
      <Route
        points={[
          [755, 469],
          [842, 469],
          [842, y + 100],
          [1040, y + 100],
        ]}
        at={at}
        duration={1.25}
        color={i ? '#a9660a' : green}
      />
      <Enter at={at}>
        <T x={942} y={y + 75} size={24} center mono>
          RunBatch
        </T>
      </Enter>
      <Enter at={2.9 + i * 0.77} dx={50} dy={0}>
        <Panel x={1040} y={y} w={480} h={197} fill={ink} stroke={ink} />
        <Icon x={1088} y={y + 55} name="worker" color={track} scale={0.85} />
        <T x={1130} y={y + 67} size={37} color={paper}>
          Worker {name}
        </T>
        <g opacity={1 - cursor}>
          <T x={1080} y={y + 124} color={track} size={25} mono>
            {t < at + 1.18 ? 'Ready' : 'Processing batch ' + name}
          </T>
          <rect x={1080} y={y + 149} width={400} height={13} rx={6} fill="#386758" />
          <rect x={1080} y={y + 149} width={400 * grow} height={13} rx={6} fill={track} />
        </g>
        <g opacity={cursor}>
          <T x={1080} y={y + 126} color={track} size={25} mono>
            Scan cursor {name}
          </T>
          {Array.from({ length: 14 }, (_, n) => (
            <rect
              key={n}
              x={1080 + n * 29}
              y={y + 149}
              width={20}
              height={13}
              rx={4}
              fill={n < (i ? 5 : 10) ? track : '#467764'}
            />
          ))}
          <path d={`M${1080 + (i ? 5 : 10) * 29 - 5} ${y + 140}v32`} stroke={paper} strokeWidth={4} />
        </g>
      </Enter>
    </>
  );
}
export function Workers() {
  const t = useTime();
  return (
    <>
      <Enter>
        <Panel x={80} y={310} w={332} h={318} fill={mint} />
        <T x={114} y={371} size={41} weight={760}>
          Registry
        </T>
        {[0, 1].map((i) => (
          <Enter key={i} at={0.7 + i * 0.65}>
            <rect x={111} y={402 + 96 * i} width={270} height={78} rx={16} fill={paper} />
            <Icon name="contract" x={154} y={440 + 96 * i} scale={0.78} />
            <T x={191} y={451 + 96 * i} size={31}>
              Process {i ? 'B' : 'A'}
            </T>
          </Enter>
        ))}
      </Enter>
      <Route
        points={[
          [412, 469],
          [495, 469],
        ]}
        at={1.95}
        duration={0.62}
      />
      <Enter at={2.05}>
        <circle cx={625} cy={469} r={130} fill={ink} />
        <circle
          cx={625}
          cy={469}
          r={117}
          fill="none"
          stroke={lime}
          strokeWidth={4}
          strokeDasharray="118 250"
          transform={`rotate(${38 * t} 625 469)`}
        />
        <Icon name="loop" x={625} y={436} color={lime} scale={1.12} />
        <T x={625} y={508} size={32} center color={paper}>
          DigestLoop
        </T>
      </Enter>
      <Enter at={5.85} dy={12}>
        <T x={625} y={301} color={muted} center size={24} mono>
          SCHEDULER
        </T>
      </Enter>
      <WorkerLane i={0} />
      <WorkerLane i={1} />
    </>
  );
}

export function Chain() {
  const t = useTime();
  const align = ramp(t, 10.3, 1.1);
  return (
    <>
      <Enter>
        <Panel x={80} y={260} w={612} h={425} fill={ink} stroke={ink} />
        <Icon name="chain" x={136} y={317} color={lime} />
        <T x={187} y={330} color={paper} size={40}>
          CKB
        </T>
        <T x={122} y={400} color={lime} size={27} mono>
          Indexer
        </T>
        <T x={122} y={601} color={lime} size={27} mono>
          Node
        </T>
        <path d="M121 508H650" stroke="#578370" strokeWidth={2} />
        {[0, 1, 2, 3].map((n) => (
          <Enter key={n} at={2.76 + n * 0.46} dy={-25}>
            <Cell x={318 + 92 * n} y={409} r={33} gold={n === 1 || n === 3} />
            <T x={318 + 92 * n} y={485} size={24} center color={n % 2 ? amber : lime} mono>
              {n % 2 ? 'B' : 'A'}
            </T>
          </Enter>
        ))}
        <Enter at={4.8}>
          <T x={456} y={330} size={26} color={paper} center>
            Intention cells
          </T>
        </Enter>
        <Enter at={14.6}>
          <Cell x={318} y={589} r={35} />
          <T x={394} y={601} size={28} color={paper}>
            Process state
          </T>
        </Enter>
      </Enter>
      <Enter at={0.3}>
        <Panel x={1016} y={260} w={504} h={425} fill="white" />
        <T x={1060} y={330} size={40}>
          Backend
        </T>
        <Icon name="scan" x={1458} y={317} color={green} scale={0.9} />
        <path d="M1057 508H1480" stroke="#c3d9cb" strokeWidth={2} />
        <T x={1058} y={382} size={28} mono color={green}>
          scan.rs
        </T>
        <T x={1058} y={578} size={28} mono color={green}>
          process.rs
        </T>
      </Enter>
      <Badge x={853} y={305} w={167} text="CkbRpc" />
      <Send x={1016} to={692} y={392} label="get_cells" at={6.8} />
      <Send x={692} to={1016} y={440} at={7.95} duration={1.03} gold />
      {[0, 1, 2, 3].map((n) => (
        <Enter key={n} at={8.6 + 0.27 * n} dx={-40} dy={0}>
          <Cell
            x={1110 + 94 * n + align * [0, 113, -89, 19][n]}
            y={437 + (n === 1 ? -45 * Math.sin(align * Math.PI) : 0)}
            r={26}
            gold={!!(n % 2)}
          />
        </Enter>
      ))}
      <Enter at={11.42} dy={10}>
        <T x={1155} y={493} size={23} center>
          Process A
        </T>
        <T x={1366} y={493} size={23} center>
          Process B
        </T>
        <T x={854} y={490} size={23} center mono color={muted}>
          process_type_hash
        </T>
      </Enter>
      <Send x={1016} to={692} y={581} at={15.35} label="get_live_cell" />
      <Send x={692} to={1016} y={643} at={16.9} duration={0.9} />
      <Enter at={17.77}>
        <Check x={1090} y={634} at={17.74} />
        <T x={1136} y={645} size={32}>
          State is live
        </T>
      </Enter>
    </>
  );
}

export function SSRI() {
  const t = useTime();
  const reveal = ramp(t, 3.7);
  const show = ramp(t, 5.6, 0.82);
  return (
    <>
      <g transform={`translate(800 ${465 - 5 * show}) scale(${1.1 - 0.1 * show})`}>
        <Panel x={-240} y={-177} w={480} h={354} fill={amber} stroke="#ffd883" radius={32} />
        <Icon name="contract" x={0} y={-99} scale={1.5} />
        <g opacity={1 - reveal}>
          <T x={0} y={3} center size={39}>
            Who sets the
          </T>
          <T x={0} y={62} center size={47} weight={780}>
            scan limits?
          </T>
        </g>
        <g opacity={reveal}>
          <T x={0} y={-10} size={54} center weight={800}>
            Process
          </T>
          <T x={0} y={38} center size={29}>
            App contract
          </T>
        </g>
        <g opacity={show}>
          <Badge x={0} y={106} w={351} text="SSRI in CKB-VM" fill={ink} color={paper} size={27} />
        </g>
      </g>
      <Enter at={5.65} dx={-32} dy={0}>
        <Icon name="loop" x={271} y={307} color={lime} scale={1.24} />
        <T x={271} y={382} size={44} color={paper} center>
          DigestLoop
        </T>
      </Enter>
      <Enter at={6.51} dx={32} dy={0}>
        <Icon name="worker" x={1329} y={307} color={lime} scale={1.24} />
        <T x={1329} y={382} size={44} color={paper} center>
          Worker
        </T>
      </Enter>
      <Route
        points={[
          [271, 424],
          [560, 424],
        ]}
        at={7.56}
        duration={1.18}
        color={lime}
      />
      <Route
        points={[
          [1329, 424],
          [1040, 424],
        ]}
        at={8.5}
        duration={1.15}
        color={lime}
      />
      <Enter at={10.5}>
        <Badge x={271} y={482} w={367} text="new_context → batch" fill={mint} />
      </Enter>
      <Send x={560} to={270} y={539} at={11.58} gold dark />
      <Enter at={12.06}>
        <T x={271} y={596} size={32} color={paper} center>
          Batch limit
        </T>
      </Enter>
      <Enter at={13.65}>
        <T x={271} y={644} size={32} color={paper} center>
          Scan order
        </T>
      </Enter>
      <Enter at={15.45}>
        <Badge x={1329} y={482} w={354} text="handle" fill={mint} />
      </Enter>
      {[0, 1, 2].map((n) => {
        const p = ramp(t, 15.83 + n * 1.16, 1.13);
        return (
          <g key={n} opacity={Math.sin(p * Math.PI)}>
            <Cell x={1329 - p * 284} y={424} r={24} />
            <Cell x={1379 - p * 284} y={424} r={24} />
          </g>
        );
      })}
      <Enter at={16.05} dy={12}>
        <T x={1329} y={549} size={27} color={paper} center>
          {t < 20.35 ? 'Update context' : 'Context ready'}
        </T>
        {[0, 1, 2].map((i) => (
          <rect
            key={i}
            x={1209 + i * 84}
            y={568}
            width={72}
            height={9}
            rx={4}
            fill={t > 16.61 + i * 1.16 ? lime : '#50836f'}
          />
        ))}
      </Enter>
      <Enter at={20.35}>
        <Badge x={1329} y={628} w={354} text="assemble" fill={amber} />
      </Enter>
      <Route
        points={[
          [1040, 600],
          [1100, 600],
          [1100, 682],
          [1284, 682],
        ]}
        at={21.6}
        color={amber}
      />
      <Enter at={22.51}>
        <T x={1302} y={691} color={amber} size={27} mono>
          Tx proposal
        </T>
      </Enter>
    </>
  );
}
