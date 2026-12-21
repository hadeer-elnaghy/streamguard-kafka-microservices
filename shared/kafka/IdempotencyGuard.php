<?php

namespace StreamGuard\Kafka;

use Closure;
use Illuminate\Support\Facades\DB;

final class IdempotencyGuard
{
    public static function runOnce(EventEnvelope $event, Closure $callback): bool
    {
        return DB::transaction(function () use ($event, $callback) {
            $exists = DB::table('processed_events')
                ->where('event_id', $event->eventId)
                ->lockForUpdate()
                ->exists();

            if ($exists) {
                return false;
            }

            $callback();

            DB::table('processed_events')->insert([
                'event_id'       => $event->eventId,
                'event_type'     => $event->eventType,
                'correlation_id' => $event->correlationId,
                'processed_at'   => now(),
            ]);

            return true;
        });
    }
}
