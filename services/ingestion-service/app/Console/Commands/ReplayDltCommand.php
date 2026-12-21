<?php

namespace App\Console\Commands;

use Illuminate\Console\Command;
use StreamGuard\Kafka\DltReplayer;

class ReplayDltCommand extends Command
{
    protected $signature = 'dlt:replay {--inspect : Only inspect messages without replaying} {--limit=100}';
    protected $description = 'Inspect or replay dead-lettered messages from transactions.dlt back into transactions.raw';

    public function handle(DltReplayer $replayer): int
    {
        $inspect = (bool) $this->option('inspect');
        $limit   = (int) $this->option('limit');
        $items   = $replayer->inspectOrReplay(replay: !$inspect, limit: $limit);

        if (empty($items)) {
            $this->info('No messages found in [transactions.dlt].');
            return 0;
        }

        $verb = $inspect ? 'Found' : 'Replayed';
        $this->info("{$verb} " . count($items) . ' message(s) in [transactions.dlt]:');
        foreach ($items as $item) {
            $this->line("  - offset={$item['offset']} key={$item['key']} event_id={$item['event_id']} error={$item['error']}");
        }

        return 0;
    }
}
