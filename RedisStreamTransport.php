<?php

declare(strict_types=1);

namespace GalacticShrine\Ender\Bridge\RedisMessenger;

use GalacticShrine\Ender\Bridge\RedisClient\RedisClientInterface;
use GalacticShrine\Ender\Contracts\Identity\IdentifierFactoryInterface;
use GalacticShrine\Ender\Messenger\Envelope;
use GalacticShrine\Ender\Messenger\Serialization\MessageCodecInterface;
use GalacticShrine\Ender\Messenger\Transport\TransportInterface;
use InvalidArgumentException;
use LogicException;
use RuntimeException;
use Throwable;
use WeakMap;

/**
 * Redis Streams consumer-group transport. Redis >=6.2; XAUTOCLAIM recovers leases.
 * Acknowledge/requeue/dead-letter operations use atomic server-side scripts and
 * verify consumer ownership. Semantics are at-least-once, not exactly-once.
 * Each worker MUST use a unique Consumer name.
 */
final class RedisStreamTransport implements TransportInterface
{
    private const string ACK_SCRIPT = <<<'LUA'
-- ENDER_STREAM_ACK_V1
local entry = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if #entry == 0 or entry[1][2] ~= ARGV[3] then return 0 end
redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
redis.call('XDEL', KEYS[1], ARGV[2])
return 1
LUA;

    private const string MOVE_SCRIPT = <<<'LUA'
-- ENDER_STREAM_MOVE_V1
local entry = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if #entry == 0 or entry[1][2] ~= ARGV[3] then return 0 end
redis.call('XADD', KEYS[2], '*',
    'id_type', ARGV[4], 'id_value', ARGV[5],
    'type', ARGV[6], 'payload', ARGV[7], 'attempts', ARGV[8])
redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
redis.call('XDEL', KEYS[1], ARGV[2])
return 1
LUA;

    /** @var WeakMap<Envelope, array{stream_id: string, fields: array<string,string>}> */
    private WeakMap $Pending;
    private readonly string $Stream;
    private readonly string $DeadLetters;

    public function __construct(
        private readonly RedisClientInterface $Redis,
        private readonly IdentifierFactoryInterface $Ids,
        private readonly MessageCodecInterface $Codec,
        string $Queue = 'default',
        private readonly string $Group = 'ender-workers',
        private readonly string $Consumer = 'worker-1',
        private readonly int $VisibilityTimeoutMs = 60000,
        private readonly int $MaxAttempts = 3,
    ) {
        foreach ([$Queue, $Group, $Consumer] as $Value) {
            if (!preg_match('/\A[a-zA-Z0-9_.-]{1,96}\z/D', $Value)) {
                throw new InvalidArgumentException('Queue, group and consumer must be safe names.');
            }
        }
        if ($VisibilityTimeoutMs < 1 || $MaxAttempts < 1) {
            throw new InvalidArgumentException('Invalid Redis message retry configuration.');
        }
        $this->Pending = new WeakMap();
        // Redis Cluster-safe pair of keys: both share a {hash-tag} slot.
        $this->Stream = 'ender:{' . $Queue . '}:stream';
        $this->DeadLetters = 'ender:{' . $Queue . '}:dead';
        try {
            $Reply = $this->Redis->Command('XGROUP', 'CREATE', $this->Stream, $Group, '0', 'MKSTREAM');
            if ($Reply === false) {
                throw new RuntimeException('Redis XGROUP CREATE failed.');
            }
        } catch (Throwable $Error) {
            if (!str_contains(strtoupper($Error->getMessage()), 'BUSYGROUP')) {
                throw $Error;
            }
        }
    }

    public function Send(Envelope $Envelope): void
    {
        $Data = $this->Codec->Encode($Envelope->Message);
        $Result = $this->Redis->Command('XADD', $this->Stream, '*',
            'id_type', $Envelope->Id->GetType(), 'id_value', $Envelope->Id->ToStorageString(),
            'type', $Data['type'], 'payload', $Data['payload'], 'attempts', '1');
        if (!is_string($Result) || $Result === '') {
            throw new RuntimeException('Redis rejected the message.');
        }
    }

    public function Receive(): ?Envelope
    {
        $Claim = $this->Redis->Command('XAUTOCLAIM', $this->Stream, $this->Group, $this->Consumer,
            (string) $this->VisibilityTimeoutMs, '0-0', 'COUNT', '1');
        $Entries = is_array($Claim) && isset($Claim[1]) && is_array($Claim[1]) ? $Claim[1] : [];
        if ($Entries === []) {
            $Read = $this->Redis->Command('XREADGROUP', 'GROUP', $this->Group, $this->Consumer,
                'COUNT', '1', 'STREAMS', $this->Stream, '>');
            $Entries = is_array($Read) && isset($Read[0][1]) && is_array($Read[0][1]) ? $Read[0][1] : [];
        }
        if ($Entries === []) { return null; }
        $Entry = $Entries[0];
        if (!is_array($Entry) || !is_string($Entry[0] ?? null) || !is_array($Entry[1] ?? null)) {
            throw new RuntimeException('Unexpected Redis Stream entry.');
        }
        $Fields = $this->Fields($Entry[1]);
        foreach (['id_type', 'id_value', 'type', 'payload', 'attempts'] as $Field) {
            if (!isset($Fields[$Field])) {
                throw new RuntimeException('Incomplete Redis Stream message; manual dead-letter recovery required.');
            }
        }
        $Identifier = $this->Ids->FromString($Fields['id_value']);
        if ($Identifier->GetType() !== $Fields['id_type']) {
            throw new RuntimeException('Stored message ID provider differs from the configured provider.');
        }
        $Message = $this->Codec->Decode($Fields['type'], $Fields['payload']);
        $Envelope = new Envelope($Identifier, $Message);
        $this->Pending[$Envelope] = ['stream_id' => $Entry[0], 'fields' => $Fields];
        return $Envelope;
    }

    public function Acknowledge(Envelope $Envelope): void
    {
        $Pending = $this->RequirePending($Envelope);
        $Result = $this->Redis->Command('EVAL', self::ACK_SCRIPT, '1', $this->Stream,
            $this->Group, $Pending['stream_id'], $this->Consumer);
        if ((int) $Result !== 1) {
            throw new LogicException('Message ownership expired or was transferred.');
        }
        unset($this->Pending[$Envelope]);
    }

    public function Reject(Envelope $Envelope, bool $Requeue = false): void
    {
        $Pending = $this->RequirePending($Envelope);
        $Fields = $Pending['fields'];
        $Attempts = filter_var($Fields['attempts'], FILTER_VALIDATE_INT);
        if ($Attempts === false || $Attempts < 1) {
            throw new RuntimeException('Invalid Redis message attempt count.');
        }
        $Retry = $Requeue && $Attempts < $this->MaxAttempts;
        $Destination = $Retry ? $this->Stream : $this->DeadLetters;
        $Result = $this->Redis->Command('EVAL', self::MOVE_SCRIPT, '2', $this->Stream, $Destination,
            $this->Group, $Pending['stream_id'], $this->Consumer,
            $Fields['id_type'], $Fields['id_value'], $Fields['type'], $Fields['payload'], (string) ($Attempts + 1));
        if ((int) $Result !== 1) {
            throw new LogicException('Message ownership expired or was transferred.');
        }
        unset($this->Pending[$Envelope]);
    }

    /** @return array{stream_id:string,fields:array<string,string>} */
    private function RequirePending(Envelope $Envelope): array
    {
        return $this->Pending[$Envelope]
            ?? throw new LogicException('Envelope is not pending for this consumer.');
    }

    /** @param array<mixed> $Flat @return array<string,string> */
    private function Fields(array $Flat): array
    {
        if (count($Flat) % 2 !== 0) { throw new RuntimeException('Malformed Redis Stream field list.'); }
        $Fields = [];
        for ($Index = 0; $Index < count($Flat); $Index += 2) {
            if (!is_string($Flat[$Index]) || !is_string($Flat[$Index + 1])) {
                throw new RuntimeException('Malformed Redis Stream field values.');
            }
            $Fields[$Flat[$Index]] = $Flat[$Index + 1];
        }
        return $Fields;
    }
}
