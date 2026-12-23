import { Box, Spore } from './artwork';
import {
  Badge,
  Cell,
  Check,
  Enter,
  Icon,
  Panel,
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

// Use the same abbreviated recipient and inventory reference throughout the example.
const recipient = 'ckt1…7c26';
const inventory = '0x4444…4444:0';

function Click({ at, x, y }: { at: number; x: number; y: number }) {
  const t = useTime(),
    move = ramp(t, at - 0.72, 0.7),
    tap = ramp(t, at, 0.4);
  return (
    <g opacity={ramp(t, at - 0.7, 0.25) * (1 - ramp(t, at + 0.31, 0.43))}>
      <circle
        cx={x}
        cy={y}
        r={45 * tap}
        opacity={tap * (1 - tap) * 3}
        fill="none"
        stroke={green}
        strokeWidth={5}
      />
      <g
        transform={`translate(${x + 83 * (1 - move)} ${y + 75 * (1 - move)}) scale(${1 - 0.16 * Math.sin(Math.PI * tap)})`}
      >
        <path
          d="M0 0L16 52L25 34L43 53L53 44L34 25L54 18Z"
          stroke="white"
          strokeWidth={4}
          strokeLinejoin="round"
          fill={ink}
        />
      </g>
    </g>
  );
}

export function Request() {
  const t = useTime();
  const select = ramp(t, 7.2, 0.66),
    review = ramp(t, 9.78, 0.86),
    send = ramp(t, 16.4, 0.96);
  const signed = t >= 15.58;
  return (
    <>
      <g opacity={1 - review}>
        <Enter at={0.06}>
          <path d="M135 567H1465L1510 594H90Z" fill="#b9dcc5" stroke={ink} strokeWidth={3} />
          <path d="M90 594H1510V610H90Z" fill="#6ca493" stroke={ink} strokeWidth={3} />
        </Enter>
        <Enter at={1.03} dy={12}>
          <Badge
            x={800}
            y={663}
            w={618}
            text="Two transactions   ·   One signature"
            fill={t > 4.12 ? amber : mint}
            size={26}
          />
        </Enter>
      </g>
      {[0, 1, 2].map((n) => {
        const chosen = n === 1,
          x = 800 + (n - 1) * 445 - (chosen ? 535 * review : 0);
        const y = 462 - (chosen ? 48 * select : 0) + 49 * review;
        return (
          <Enter key={n} at={0.32 + 0.2 * n} dy={-31}>
            <g opacity={chosen ? 1 : (1 - 0.68 * select) * (1 - review)}>
              <g
                transform={`translate(${x} ${y}) scale(${1.11 + (chosen ? 0.18 * select - 0.15 * review : 0)})`}
              >
                <Box variant={n} />
              </g>
              <T x={x} y={chosen ? 313 - 64 * select + 55 * review : 313} size={32} center>
                Box {n + 1}
              </T>
            </g>
          </Enter>
        );
      })}
      <Click at={7.22} x={839} y={488} />
      <g opacity={select * (1 - review)}>
        <Badge
          x={800}
          y={581}
          w={437}
          fill={ink}
          color={paper}
          text={t >= 8.32 ? 'Recipient  ' + recipient : 'Box 2 selected'}
        />
      </g>
      <Enter at={10.15}>
        <Badge x={265} y={642} w={325} text={inventory} fill={amber} />
      </Enter>
      <g transform={`translate(${160 * (1 - send)} 0)`}>
        <Enter at={9.94} dx={40} dy={0}>
          <Panel x={480} y={257} w={602} h={433} fill={ink} stroke={ink} />
          <Icon name="user" x={539} y={314} color={lime} />
          <T x={586} y={328} color={paper} size={36}>
            My wallet
          </T>
          <T x={1047} y={325} size={23} color={lime} end mono>
            TX 1 · Intention
          </T>
          {['Process', 'Box', 'Recipient', 'Deposit'].map((field, i) => (
            <Enter at={10.19 + i * 0.56} key={field} dy={8}>
              <path d={`M516 ${354 + i * 59}H1048`} stroke="#437260" strokeWidth={2} />
              <T x={516} y={394 + i * 59} color={paper} size={27} weight={510}>
                {field}
              </T>
              <T x={1047} y={394 + i * 59} color={i === 1 ? amber : lime} end mono size={27}>
                {['Spore Blindbox', inventory, recipient, '600 CKB'][i]}
              </T>
            </Enter>
          ))}
          <Enter at={13.23} dy={9}>
            <rect x={516} y={608} width={532} height={60} rx={16} fill={signed ? mint : lime} />
            <T x={782} y={648} size={28} center weight={750}>
              {signed ? 'Signed' : 'Sign and send'}
            </T>
            <Check x={676} y={638} r={18} at={15.58} />
          </Enter>
          <Click at={15.55} x={919} y={641} />
        </Enter>
      </g>
      <g opacity={1 - send}>
        <Send x={399} to={640} at={10.25} y={459} label="OutPoint" gold />
      </g>
      <g opacity={send}>
        <Icon name="chain" x={1371} y={295} color={green} />
        <T x={1371} y={363} center size={34}>
          CKB
        </T>
      </g>
      <Send x={1082} to={1294} at={17.23} duration={1.54} y={461} label="Tx 1" gold />
      <Enter at={18.77} dx={-28} dy={0}>
        <Cell x={1371} y={461} gold r={62} />
        <T x={1371} y={588} center size={30}>
          Intention cell
        </T>
        <Badge x={1371} y={642} text="600 CKB" w={228} fill={amber} />
        <Check x={1433} y={491} at={20.64} />
      </Enter>
    </>
  );
}

// The indexer supplies live cells. The scanner matches their Process IDs
// locally, and the one-box policy limits this worker's batch to one request.
function Routing() {
  const t = useTime(),
    inspect = ramp(t, 5.51),
    selected = ramp(t, 9.6);
  const cells = [
    { label: 'Other app', id: 'A', y: 381 },
    { label: 'Your cell', id: 'B', y: 483 },
    { label: 'Other box', id: 'B', y: 585 },
  ];
  return (
    <>
      <Enter at={-0.21}>
        <Panel x={80} y={265} w={403} h={421} fill={ink} stroke={ink} />
        <Icon name="chain" x={130} y={323} color={lime} />
        <T x={173} y={335} size={35} color={paper}>
          CKB indexer
        </T>
        {cells.map(({ label, id, y }, i) => (
          <Enter at={0.14 + i * 0.25} key={label} dy={13}>
            <rect x={103} y={y - 14} width={357} height={89} rx={15} fill={i === 1 ? '#fbda8a' : '#255945'} />
            <Cell x={157} y={y + 30} r={25} gold={i === 1} />
            <T x={206} y={y + 39} size={27} color={i === 1 ? ink : paper}>
              {label}
            </T>
            <g opacity={inspect}>
              <circle cx={413} cy={y + 31} r={22} fill={i === 1 ? ink : mint} />
              <T x={413} y={y + 39} center size={23} mono color={i === 1 ? amber : ink}>
                {id}
              </T>
            </g>
          </Enter>
        ))}
      </Enter>
      <Enter at={2.25}>
        <Panel x={620} y={265} w={392} h={421} fill={mint} />
        <Icon name="loop" x={666} y={323} scale={0.89} />
        <T x={704} y={335} size={35}>
          DigestLoop
        </T>
        <T x={816} y={407} center color={green} mono size={25}>
          scan.rs
        </T>
        <g opacity={1 - ramp(t, 5.22, 0.26)}>
          <Icon x={816} y={505} name="scan" scale={1.44} />
          <T x={816} y={610} center size={27}>
            Find live cells
          </T>
        </g>
        <g opacity={inspect}>
          <T x={816} y={469} center size={25} mono>
            process_type_hash
          </T>
          <Badge x={816} y={536} text="B = Blindbox" w={282} fill={amber} />
          <T x={816} y={628} center size={27}>
            {t < 9.5 ? 'Match the ID' : 'Dispatch Box 2'}
          </T>
        </g>
      </Enter>
      <Send x={620} to={483} y={404} at={2.73} duration={0.9} label="Scan" />
      <Send x={483} to={620} y={512} at={4.14} duration={1.03} gold />
      <g opacity={selected}>
        <Send x={1012} to={1152} y={512} at={9.68} duration={1.13} label="Batch" gold />
      </g>
      <Enter at={10.15} dx={35} dy={0}>
        <Panel x={1152} y={265} w={368} h={421} fill="white" />
        <Icon name="worker" x={1200} y={321} scale={0.85} />
        <T x={1241} y={334} size={32}>
          Worker B
        </T>
        <g transform="translate(1336 453) scale(.73)">
          <Box variant={1} />
        </g>
        <T x={1336} y={583} center size={27}>
          Box 2 · 600 CKB
        </T>
        <Enter at={12.52} dy={9}>
          <Badge x={1336} y={638} w={310} text="1 per batch" fill={amber} />
        </Enter>
      </Enter>
    </>
  );
}

function Assembly() {
  const t = useTime();
  const checks = [
    { name: 'Box 2 is live', detail: 'HostQuery', begin: 17.32, checked: 18.62 },
    { name: 'Price covered', detail: '600 CKB', begin: 19.69, checked: 20.87 },
    { name: 'Transaction ready', detail: 'assemble', begin: 22.15, checked: 23.82 },
  ];
  return (
    <>
      <Enter at={14.9}>
        <Panel x={80} y={255} w={405} h={430} fill={ink} stroke={ink} />
        <T x={123} y={322} size={34} color={paper}>
          Tx 2 inputs
        </T>
        {['Your Intention', 'Box 2 Spore', 'Process state'].map((s, i) => (
          <Enter key={s} at={[15.26, 17.75, 21.52][i]} dy={12}>
            {i === 1 ? (
              <g transform="translate(151 500) scale(.33)">
                <Box variant={1} />
              </g>
            ) : (
              <Cell x={151} y={394 + i * 106} gold={i === 0} r={30} />
            )}
            <T x={216} y={405 + i * 106} color={i === 1 ? amber : paper} size={26}>
              {s}
            </T>
          </Enter>
        ))}
      </Enter>
      <Enter at={15}>
        <Panel x={622} y={255} w={515} h={430} fill="white" />
        <Icon x={680} y={314} name="worker" />
        <T x={729} y={327} size={34}>
          Blind box worker
        </T>
        <Badge x={879} y={387} w={432} text="SSRI  /  Local CKB-VM" fill={mint} size={24} />
        {checks.map(({ name, detail, begin, checked }, i) => (
          <Enter key={name} at={begin} dy={9}>
            <Check x={675} y={470 + i * 79} at={checked} r={19} />
            <T x={710} y={479 + i * 79} size={25}>
              {name}
            </T>
            <T x={1101} y={479 + i * 79} size={21} mono color={green} end>
              {detail}
            </T>
          </Enter>
        ))}
      </Enter>
      <Send x={485} to={622} y={492} at={21.76} duration={1.06} gold />
      <Enter at={24.5}>
        <Icon name="chain" x={1410} y={332} scale={1.42} />
        <T x={1410} y={408} size={32} center>
          CKB node
        </T>
        <Badge
          x={1410}
          y={635}
          text={t < 27.08 ? 'Preflight' : 'Pending'}
          w={210}
          fill={t < 27.08 ? mint : amber}
        />
      </Enter>
      <Send x={1137} to={1368} y={477} at={25} duration={0.65} label="Test" />
      <Check x={1410} y={477} at={25.75} r={25} />
      <Send x={1137} to={1410} y={564} at={26.23} duration={0.94} gold label="Submit Tx 2" />
    </>
  );
}

export function Worker() {
  const t = useTime();
  return (
    <>
      <g opacity={1 - ramp(t, 14.61, 0.43)}>
        <Routing />
      </g>
      <g opacity={ramp(t, 15.03, 0.44)}>
        <Assembly />
      </g>
    </>
  );
}

// All three outputs exist at commitment. Only the emphasis moves between them.
// The recipient wallet is a view of the new output, never an extra transfer.
export function Reveal() {
  const t = useTime();
  const open = ramp(t, 0.44, 1.03),
    rise = ramp(t, 1, 1.34);
  const toWallet = ramp(t, 10.85, 0.94),
    sync = ramp(t, 13.64, 0.86);
  const rows = [
    { icon: 'bank', label: 'Treasury', value: '600 CKB', at: 0 },
    { icon: 'loop', label: 'New state', value: 'Fee paid', at: 3.26 },
    { icon: 'user', label: 'Spore owner', value: recipient, at: 5.89 },
  ] as const;
  return (
    <>
      <g opacity={1 - toWallet}>
        <g transform={`translate(326 ${458 + 85 * rise}) scale(${1.29 - 0.32 * rise})`}>
          <Box variant={1} open={open} />
        </g>
        <Badge x={326} y={675} w={424} text="Box 2  /  Tx 2 committed" fill={lime} />
        <Enter at={0.18} dy={12}>
          <path
            d="M500 468H639V320H760M639 468H760M639 468V616H760"
            stroke={lime}
            fill="none"
            strokeWidth={4}
            strokeLinejoin="round"
          />
          {rows.map(({ icon, label, value, at }, i) => {
            const y = 320 + i * 148,
              focus = ramp(t, at, 0.4) * (1 - ramp(t, rows[i + 1]?.at ?? 10.8, 0.36));
            return (
              <g key={label} opacity={0.7 + 0.3 * focus}>
                <path d={`M760 ${y}l-17 -10v20Z`} fill={lime} />
                <Panel x={760} y={y - 57} w={760} h={114} fill={i === 2 ? '#ffe5a5' : mint} stroke={deep} />
                <Icon name={icon} x={824} y={y} />
                <T x={880} y={y + 12} size={35}>
                  {label}
                </T>
                <T x={1470} y={y + 11} size={31} mono end>
                  {value}
                </T>
              </g>
            );
          })}
          <Check x={595} y={468} r={27} at={0.71} />
        </Enter>
      </g>
      <g opacity={toWallet}>
        <Panel x={307} y={252} w={986} h={443} fill={paper} stroke={mint} radius={36} />
        <Icon name="user" x={379} y={315} />
        <T x={430} y={328} size={39} weight={745}>
          My wallet
        </T>
        <Badge x={1073} y={314} w={328} text={recipient} fill={amber} size={28} />
        <path d="M356 374H1244" stroke="#bdd6c7" strokeWidth={2} />
        <T x={369} y={438} size={31} color={green}>
          Collectibles
        </T>
        <g opacity={1 - ramp(t, 13.36, 0.26)}>
          <g transform={`rotate(${t * 140} 804 526)`}>
            <Icon name="loop" x={804} y={526} scale={1.33} color={green} />
          </g>
          <T x={804} y={615} size={30} center color={muted}>
            Syncing with CKB…
          </T>
        </g>
        <g opacity={sync}>
          <Panel x={363} y={470} w={876} h={181} fill={mint} stroke="#b9dac6" radius={19} />
          <T x={598} y={545} size={41} weight={760}>
            Spore · Box 2
          </T>
          <T x={598} y={598} size={27} color={green}>
            Same ID and content
          </T>
          <Check x={1166} y={558} r={29} at={14.52} />
          <T x={1221} y={438} end color={green} mono size={24}>
            {t < 17.07 ? '1 item' : 'Received'}
          </T>
        </g>
      </g>
      <g
        opacity={rise * (1 - toWallet) + sync}
        transform={`translate(${326 + 153 * toWallet} ${454 - 101 * rise + 204 * toWallet}) scale(${(1.31 - 0.4 * toWallet) * rise})`}
      >
        <Spore />
      </g>
    </>
  );
}
