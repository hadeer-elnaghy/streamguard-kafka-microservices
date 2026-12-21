<?php

namespace App\Console\Commands;

use Illuminate\Console\Command;
use Illuminate\Support\Facades\DB;

class WipeLedgerCommand extends Command
{
    protected $signature = 'ledger:wipe';
    protected $description = 'Simulate a catastrophic DB wipe of account_ledgers + processed_events before a Kafka Time-Travel Replay';

    public function handle(): int
    {
        DB::table('account_ledgers')->truncate();
        DB::table('processed_events')->truncate();
        $this->warn('[☠] Wiped account_ledgers and processed_events! Ready for Kafka offset-0 replay.');

        return 0;
    }
}
