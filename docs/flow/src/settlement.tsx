import {
  Badge,
  Check,
  Enter,
  Icon,
  Panel,
  Route,
  Send,
  T,
  amber,
  green,
  ink,
  lime,
  mint,
  muted,
  paper,
  useTime,
} from './graphics';

export function Submit() {
  const t = useTime();
  return (
    <>
      <Enter>
        <Panel x={80} y={265} w={440} h={410} fill={ink} stroke={ink} />
        <Icon name="worker" x={141} y={329} color={lime} />
        <T x={199} y={342} size={42} color={paper}>
          Worker
        </T>
        <T x={123} y={419} size={27} mono color={lime}>
          Tx proposal
        </T>
        {['Inputs', 'Final fee'].map((label, i) => (
          <Enter key={label} at={0.55 + i * 1.46}>
            <T x={126} y={501 + 78 * i} color={paper}>
              {label}
            </T>
            <Check x={449} y={490 + 78 * i} at={1.25 + i * 1.52} />
          </Enter>
        ))}
        <Enter at={3.21}>
          <path d="M123 618H472" stroke={lime} strokeWidth={5} />
        </Enter>
      </Enter>
      <Enter at={1.12}>
        <Panel x={1080} y={265} w={440} h={410} fill={mint} />
        <Icon name="chain" x={1145} y={329} />
        <T x={1200} y={342} size={42}>
          CKB node
        </T>
        <T x={1126} y={418} color={green} size={27} mono>
          Preflight
        </T>
        <T x={1126} y={486} size={33}>
          {t < 4.95 ? 'Waiting' : t < 6 ? 'Checking…' : 'Passed'}
        </T>
        <Check x={1440} y={473} at={6.0} />
        <path d="M1126 523H1474" stroke="#9ac9ae" strokeWidth={2} />
        <Enter at={9.17}>
          <Badge x={1300} y={595} text="Tx pending" fill={amber} w={342} size={27} />
        </Enter>
      </Enter>
      <Enter at={2.64}>
        <Badge x={800} y={291} w={164} text="CkbRpc" />
      </Enter>
      <Send x={520} to={1080} y={416} at={3.87} duration={1.13} label="test_tx_pool_accept" />
      <Send x={1080} to={520} y={519} at={6.17} label="OK" duration={0.9} />
      <Send x={520} to={1080} y={623} at={8.15} duration={1.08} label="send_transaction" gold />
    </>
  );
}

export function Feedback() {
  const t = useTime();
  const count = Math.min(24, 1 + Math.floor(23 * Math.min(1, Math.max(0, (t - 11.22) / 2.2))));
  const seen = t >= 9.48,
    done = count === 24;
  return (
    <>
      <Enter>
        <Panel x={80} y={266} w={354} h={139} fill={ink} stroke={ink} />
        <Icon name="loop" x={137} y={337} color={lime} />
        <T x={190} y={348} size={37} color={paper}>
          DigestLoop
        </T>
        <Panel x={1166} y={266} w={354} h={139} fill={mint} />
        <Icon name="worker" x={1236} y={337} />
        <T x={1292} y={348} size={37}>
          Worker
        </T>
      </Enter>
      <Send x={1166} to={434} y={340} label="Batch report" at={0.34} duration={1.2} />
      <Enter at={1.63}>
        <T x={800} y={391} size={25} mono center color={muted}>
          Current tick
        </T>
      </Enter>
      <Enter at={2.67}>
        <Panel x={80} y={459} w={1440} h={238} fill={ink} stroke={ink} />
        <Icon name="chain" x={146} y={527} color={lime} />
        <T x={197} y={540} color={paper} size={36}>
          CKB node
        </T>
        <Badge
          x={268}
          y={620}
          w={294}
          text={done ? 'Confirmed' : seen ? 'In block' : t < 4.56 ? 'Tx status?' : 'Pending'}
          fill={seen ? lime : amber}
          size={27}
        />
      </Enter>
      <Route
        points={[
          [200, 405],
          [200, 459],
        ]}
        at={7.2}
        duration={0.72}
      />
      <Route
        points={[
          [307, 459],
          [307, 405],
        ]}
        at={8.26}
        duration={0.81}
        dashed
      />
      <Enter at={7.1}>
        <T x={503} y={536} size={27} mono color={lime}>
          Later ticks
        </T>
        <T x={503} y={619} size={30} color={paper}>
          Block hash
        </T>
        <Check x={716} y={609} at={9.37} />
        <path d="M800 497V658" stroke="#547c68" strokeWidth={2} />
      </Enter>
      <Enter at={9.55}>
        <T x={858} y={537} size={28} color={paper}>
          Confirmations
        </T>
        <T x={1455} y={541} size={38} mono end color={lime}>
          {count} / 24
        </T>
        {Array.from({ length: 24 }, (_, i) => (
          <rect
            x={858 + i * 25.1}
            y={573}
            width={19}
            height={38}
            rx={5}
            key={i}
            fill={i < count ? lime : '#4b7764'}
          />
        ))}
        <T x={858} y={658} size={23} mono color={mint}>
          Example depth · time compressed
        </T>
      </Enter>
    </>
  );
}
