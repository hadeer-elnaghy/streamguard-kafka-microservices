<?php

namespace App\Http\Controllers;

use Illuminate\Http\JsonResponse;
use Illuminate\Http\Request;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Str;
use StreamGuard\Kafka\KafkaConfig;

class TransactionController
{
    public function index(): JsonResponse
    {
        return response()->json(DB::table('transactions')->orderByDesc('id')->limit(100)->get());
    }

    public function store(Request $request): JsonResponse
    {
        $validated = $request->validate([
            'account_id'      => 'required|string|max:64',
            'type'            => 'required|in:deposit,withdraw',
            'amount_cents'    => 'required|integer|min:1',
            'merchant'        => 'sometimes|nullable|string|max:120',
            'simulate_poison' => 'sometimes|boolean',
        ]);

        $correlationId = $request->header('X-Correlation-Id') ?: (string) Str::uuid();
        $eventId       = (string) Str::uuid();
        $now           = now();

        DB::transaction(function () use ($validated, $correlationId, $eventId, $now) {
            $txId = DB::table('transactions')->insertGetId([
                'event_id'       => $eventId,
                'account_id'     => $validated['account_id'],
                'type'           => $validated['type'],
                'amount_cents'   => $validated['amount_cents'],
                'merchant'       => $validated['merchant'] ?? 'Terminal-POS',
                'correlation_id' => $correlationId,
                'created_at'     => $now,
                'updated_at'     => $now,
            ]);

            DB::table('outbox_messages')->insert([
                'event_id'       => $eventId,
                'topic'          => KafkaConfig::transactionsTopic(),
                'partition_key'  => $validated['account_id'], // Strict per-account Kafka partition ordering!
                'event_type'     => 'transaction.recorded',
                'correlation_id' => $correlationId,
                'payload'        => json_encode([
                    'transaction_id'  => $txId,
                    'account_id'      => $validated['account_id'],
                    'type'            => $validated['type'],
                    'amount_cents'    => (int) $validated['amount_cents'],
                    'merchant'        => $validated['merchant'] ?? 'Terminal-POS',
                    'simulate_poison' => (bool) ($validated['simulate_poison'] ?? false),
                ]),
                'created_at'     => $now,
                'updated_at'     => $now,
            ]);
        });

        return response()->json([
            'event_id'       => $eventId,
            'account_id'     => $validated['account_id'],
            'type'           => $validated['type'],
            'amount_cents'   => (int) $validated['amount_cents'],
            'correlation_id' => $correlationId,
        ], 201)->header('X-Correlation-Id', $correlationId);
    }

    /**
     * Ingest a high-volume burst of keyed deposits/withdrawals for ordering & lag benchmarks.
     */
    public function burst(Request $request): JsonResponse
    {
        $validated = $request->validate([
            'count'    => 'sometimes|integer|min:1|max:2000',
            'accounts' => 'sometimes|integer|min:1|max:50',
        ]);

        $count    = (int) ($validated['count'] ?? 100);
        $accounts = (int) ($validated['accounts'] ?? 5);
        $now      = now();
        $batchId  = substr((string) Str::uuid(), 0, 8);

        $txRows     = [];
        $outboxRows = [];
        $expected   = [];

        for ($i = 1; $i <= $count; $i++) {
            $accId  = 'acc-' . (($i % $accounts) + 1);
            $type   = ($i % 3 === 0) ? 'withdraw' : 'deposit';
            $amount = ($type === 'deposit') ? 5000 : 2000; // Net positive so balances stay clear & verifiable
            $delta  = ($type === 'deposit') ? $amount : -$amount;

            $expected[$accId] = ($expected[$accId] ?? 0) + $delta;

            $eventId = (string) Str::uuid();
            $corrId  = (string) Str::uuid();

            $txRows[] = [
                'event_id'       => $eventId,
                'account_id'     => $accId,
                'type'           => $type,
                'amount_cents'   => $amount,
                'merchant'       => "Burst-{$batchId}",
                'correlation_id' => $corrId,
                'created_at'     => $now,
                'updated_at'     => $now,
            ];

            $outboxRows[] = [
                'event_id'       => $eventId,
                'topic'          => KafkaConfig::transactionsTopic(),
                'partition_key'  => $accId,
                'event_type'     => 'transaction.recorded',
                'correlation_id' => $corrId,
                'payload'        => json_encode([
                    'account_id'      => $accId,
                    'type'            => $type,
                    'amount_cents'    => $amount,
                    'merchant'        => "Burst-{$batchId}",
                    'simulate_poison' => false,
                ]),
                'created_at'     => $now,
                'updated_at'     => $now,
            ];
        }

        DB::transaction(function () use ($txRows, $outboxRows) {
            foreach (array_chunk($txRows, 250) as $chunk) {
                DB::table('transactions')->insert($chunk);
            }
            foreach (array_chunk($outboxRows, 250) as $chunk) {
                DB::table('outbox_messages')->insert($chunk);
            }
        });

        ksort($expected);

        return response()->json([
            'batch_id'             => $batchId,
            'ingested'             => $count,
            'expected_deltas_cents' => $expected,
        ], 201);
    }
}
