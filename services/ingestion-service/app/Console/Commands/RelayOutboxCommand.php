<?php

namespace App\Console\Commands;

use Illuminate\Console\Command;
use StreamGuard\Kafka\KafkaPublisher;
use StreamGuard\Kafka\OutboxRelayRunner;

class RelayOutboxCommand extends Command
{
    protected $signature = 'outbox:relay {--once : Process pending batch once}';
    protected $description = 'Relay pending outbox_messages from ingestion-service to Kafka (acks=all, LZ4)';

    public function handle(OutboxRelayRunner $runner, KafkaPublisher $publisher): int
    {
        $runner->run(
            producerName: 'ingestion-service',
            publisher: $publisher,
            logger: fn (string $level, string $msg) => $this->{$level}($msg),
            once: (bool) $this->option('once'),
        );

        return 0;
    }
}
