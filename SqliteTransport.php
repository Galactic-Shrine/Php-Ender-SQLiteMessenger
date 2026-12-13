<?php

declare(strict_types=1);

namespace GalacticShrine\Ender\Bridge\SQLiteMessenger;

use GalacticShrine\Translation\Contracts\ExceptionMessages;
use GalacticShrine\Ender\Contracts\Identity\IdentifierFactoryInterface;
use GalacticShrine\Ender\Messenger\Envelope;
use GalacticShrine\Ender\Messenger\Serialization\MessageCodecInterface;
use GalacticShrine\Ender\Messenger\Transport\TransportInterface;
use PDO;
use Throwable;
use InvalidArgumentException;
use LogicException;

/**
 * Single-host durable SQLite queue with atomic claims, lease recovery and dead letters.
 * Does not replace Redis/RabbitMQ/Kafka or offer exactly-once distributed delivery.
 */
final class SqliteTransport implements TransportInterface
{
    /** @var array<string, array{envelope: Envelope, token: string}> */
    private array $Pending = [];

    /** @param (\Closure(): int)|null $Clock Testable UTC epoch seconds clock. */
    public function __construct(
        private readonly PDO $Database,
        private readonly IdentifierFactoryInterface $Ids,
        private readonly MessageCodecInterface $Codec,
        private readonly string $Queue = 'default',
        private readonly int $VisibilityTimeout = 60,
        private readonly int $MaxAttempts = 3,
        private readonly ?\Closure $Clock = null,
    ) {
        if ($this->Database->getAttribute(PDO::ATTR_DRIVER_NAME) !== 'sqlite') {
            $Exception = new InvalidArgumentException('Only PDO SQLite connections are supported.');
            if (class_exists(ExceptionMessages::class)) {
                ExceptionMessages::Attach(
                    $Exception,
                    'ender.messenger.storage_incompatible',
                );
            }
            throw $Exception;
        }
        if (!preg_match('/^[A-Za-z0-9_.-]{1,128}$/D', $Queue)
            || $VisibilityTimeout < 1 || $MaxAttempts < 1) {
            $Exception = new InvalidArgumentException('Invalid queue configuration.');
            if (class_exists(ExceptionMessages::class)) {
                ExceptionMessages::Attach(
                    $Exception,
                    'ender.messenger.storage_config_invalid',
                );
            }
            throw $Exception;
        }
        $this->Database->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);
        $this->Database->setAttribute(PDO::ATTR_DEFAULT_FETCH_MODE, PDO::FETCH_ASSOC);
        $this->Database->exec('PRAGMA busy_timeout = 5000');
        $this->Database->exec('CREATE TABLE IF NOT EXISTS ender_messages (
            id_type TEXT NOT NULL, id_value TEXT NOT NULL, queue_name TEXT NOT NULL,
            message_type TEXT NOT NULL, payload TEXT NOT NULL,
            status TEXT NOT NULL, available_at INTEGER NOT NULL,
            claimed_until INTEGER, claim_token TEXT,
            attempts INTEGER NOT NULL DEFAULT 0,
            created_at INTEGER NOT NULL,
            PRIMARY KEY (id_type, id_value)
        )');
        $this->Database->exec('CREATE INDEX IF NOT EXISTS ender_messages_lookup
            ON ender_messages (queue_name, status, available_at, created_at)');
    }

    public function Send(Envelope $Envelope): void
    {
        $Encoded = $this->Codec->Encode($Envelope->Message);
        $Query = $this->Database->prepare('INSERT INTO ender_messages
            (id_type, id_value, queue_name, message_type, payload, status, available_at, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)');
        $Now = $this->Now();
        $Query->execute([
            $Envelope->Id->GetType(), $Envelope->Id->ToStorageString(), $this->Queue,
            $Encoded['type'], $Encoded['payload'], 'queued', $Now, $Now,
        ]);
    }

    public function Receive(): ?Envelope
    {
        $Now = $this->Now();
        $Token = bin2hex(random_bytes(16));
        $this->Database->exec('BEGIN IMMEDIATE');
        try {
            // Expired leases can be retried, up to MaxAttempts; exhausted records stay as dead letters.
            $Dead = $this->Database->prepare("UPDATE ender_messages SET status='dead', claim_token=NULL, claimed_until=NULL
                WHERE queue_name=? AND status='reserved' AND claimed_until<=? AND attempts>=?");
            $Dead->execute([$this->Queue, $Now, $this->MaxAttempts]);
            $Requeue = $this->Database->prepare("UPDATE ender_messages SET status='queued', claim_token=NULL, claimed_until=NULL, available_at=?
                WHERE queue_name=? AND status='reserved' AND claimed_until<=? AND attempts<?");
            $Requeue->execute([$Now, $this->Queue, $Now, $this->MaxAttempts]);

            $Select = $this->Database->prepare("SELECT * FROM ender_messages
                WHERE queue_name=? AND status='queued' AND available_at<=?
                ORDER BY available_at, created_at, id_value LIMIT 1");
            $Select->execute([$this->Queue, $Now]);
            $Row = $Select->fetch();
            if ($Row === false) {
                $this->Database->commit();
                return null;
            }
            $Update = $this->Database->prepare("UPDATE ender_messages SET status='reserved', claimed_until=?,
                claim_token=?, attempts=attempts+1 WHERE id_type=? AND id_value=? AND status='queued'");
            $Update->execute([$Now + $this->VisibilityTimeout, $Token, $Row['id_type'], $Row['id_value']]);
            if ($Update->rowCount() !== 1) {
                $Exception = new LogicException('Claim failed.');
                if (class_exists(ExceptionMessages::class)) {
                    ExceptionMessages::Attach(
                        $Exception,
                        'ender.messenger.claim_failed',
                    );
                }
                throw $Exception;
            }
            $this->Database->commit();
        } catch (Throwable $Error) {
            if ($this->Database->inTransaction()) { $this->Database->rollBack(); }
            throw $Error;
        }
        try {
            $Id = $this->Ids->FromString($Row['id_value']);
            if ($Id->GetType() !== $Row['id_type']) {
                $Exception = new LogicException('Stored identifier provider does not match the configured factory.');
                if (class_exists(ExceptionMessages::class)) {
                    ExceptionMessages::Attach(
                        $Exception,
                        'ender.messenger.identifier_incompatible',
                    );
                }
                throw $Exception;
            }
            $Envelope = new Envelope($Id, $this->Codec->Decode($Row['message_type'], $Row['payload']));
        } catch (Throwable $Error) {
            // Never lose or permanently lease a message when a codec/provider is missing.
            $Release = $this->Database->prepare("UPDATE ender_messages SET status='queued',
                claim_token=NULL, claimed_until=NULL WHERE id_type=? AND id_value=?
                AND queue_name=? AND status='reserved' AND claim_token=?");
            $Release->execute([$Row['id_type'], $Row['id_value'], $this->Queue, $Token]);
            throw $Error;
        }
        $this->Pending[$this->Key($Envelope)] = ['envelope' => $Envelope, 'token' => $Token];
        return $Envelope;
    }

    public function Acknowledge(Envelope $Envelope): void
    {
        $Pending = $this->AssertPending($Envelope);
        $Query = $this->Database->prepare("DELETE FROM ender_messages
            WHERE id_type=? AND id_value=? AND queue_name=? AND status='reserved'
            AND claim_token=? AND claimed_until>?");
        $Query->execute([$Envelope->Id->GetType(), $Envelope->Id->ToStorageString(), $this->Queue,
            $Pending['token'], $this->Now()]);
        if ($Query->rowCount() !== 1) {
            $Exception = new LogicException('Message lease expired or was claimed elsewhere.');
            if (class_exists(ExceptionMessages::class)) {
                ExceptionMessages::Attach(
                    $Exception,
                    'ender.messenger.delivery_lease_lost',
                );
            }
            throw $Exception;
        }
        unset($this->Pending[$this->Key($Envelope)]);
    }

    public function Reject(Envelope $Envelope, bool $Requeue = false): void
    {
        $Pending = $this->AssertPending($Envelope);
        $Query = $this->Database->prepare("UPDATE ender_messages
            SET status=CASE WHEN ?='yes' AND attempts<? THEN 'queued' ELSE 'dead' END,
                claim_token=NULL, claimed_until=NULL, available_at=?
            WHERE id_type=? AND id_value=? AND queue_name=? AND status='reserved'
              AND claim_token=? AND claimed_until>?");
        $Query->execute([$Requeue ? 'yes' : 'no', $this->MaxAttempts, $this->Now(),
            $Envelope->Id->GetType(), $Envelope->Id->ToStorageString(), $this->Queue,
            $Pending['token'], $this->Now()]);
        if ($Query->rowCount() !== 1) {
            $Exception = new LogicException('Message lease expired or was claimed elsewhere.');
            if (class_exists(ExceptionMessages::class)) {
                ExceptionMessages::Attach(
                    $Exception,
                    'ender.messenger.delivery_lease_lost',
                );
            }
            throw $Exception;
        }
        unset($this->Pending[$this->Key($Envelope)]);
    }

    public function Count(): int
    {
        return $this->CountStatus('queued');
    }

    public function DeadLetterCount(): int
    {
        return $this->CountStatus('dead');
    }

    private function CountStatus(string $Status): int
    {
        $Query = $this->Database->prepare('SELECT COUNT(*) FROM ender_messages WHERE queue_name=? AND status=?');
        $Query->execute([$this->Queue, $Status]);
        return (int) $Query->fetchColumn();
    }

    /** @return array{envelope: Envelope, token: string} */
    private function AssertPending(Envelope $Envelope): array
    {
        $Pending = $this->Pending[$this->Key($Envelope)] ?? null;
        if ($Pending === null || $Pending['envelope'] !== $Envelope) {
            $Exception = new LogicException('Envelope is not pending in this transport instance.');
            if (class_exists(ExceptionMessages::class)) {
                ExceptionMessages::Attach(
                    $Exception,
                    'ender.messenger.delivery_owner_invalid',
                );
            }
            throw $Exception;
        }
        return $Pending;
    }

    private function Key(Envelope $Envelope): string
    {
        return $Envelope->Id->GetType() . ':' . $Envelope->Id->ToStorageString();
    }

    private function Now(): int
    {
        return $this->Clock !== null ? ($this->Clock)() : time();
    }
}
