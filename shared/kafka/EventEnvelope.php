<?php

namespace StreamGuard\Kafka;

use Illuminate\Support\Str;

final class EventEnvelope
{
    public function __construct(
        public readonly string $eventId,
        public readonly string $eventType,
        public readonly int $eventVersion,
        public readonly string $occurredAt,
        public readonly string $correlationId,
        public readonly string $producer,
        public readonly array $payload,
    ) {}

    public static function create(
        string $eventType,
        array $payload,
        string $producer,
        ?string $eventId = null,
        ?string $correlationId = null,
        int $version = 1
    ): self {
        return new self(
            eventId: $eventId ?? (string) Str::uuid(),
            eventType: $eventType,
            eventVersion: $version,
            occurredAt: gmdate('Y-m-d\TH:i:s\Z'),
            correlationId: $correlationId ?? (string) Str::uuid(),
            producer: $producer,
            payload: $payload,
        );
    }

    public static function fromJson(string $json): self
    {
        $data = json_decode($json, true, 512, JSON_THROW_ON_ERROR);

        return new self(
            eventId: (string) $data['event_id'],
            eventType: (string) $data['event_type'],
            eventVersion: (int) ($data['event_version'] ?? 1),
            occurredAt: (string) ($data['occurred_at'] ?? gmdate('Y-m-d\TH:i:s\Z')),
            correlationId: (string) ($data['correlation_id'] ?? (string) Str::uuid()),
            producer: (string) ($data['producer'] ?? 'unknown'),
            payload: (array) ($data['payload'] ?? []),
        );
    }

    public function toArray(): array
    {
        return [
            'event_id'       => $this->eventId,
            'event_type'     => $this->eventType,
            'event_version'  => $this->eventVersion,
            'occurred_at'    => $this->occurredAt,
            'correlation_id' => $this->correlationId,
            'producer'       => $this->producer,
            'payload'        => $this->payload,
        ];
    }

    public function toJson(): string
    {
        return json_encode($this->toArray(), JSON_THROW_ON_ERROR);
    }
}
