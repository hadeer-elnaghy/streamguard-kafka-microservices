<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration {
    public function up(): void
    {
        Schema::create('account_ledgers', function (Blueprint $table) {
            $table->string('account_id', 64)->primary();
            $table->bigInteger('balance_cents')->default(0);
            $table->unsignedBigInteger('tx_count')->default(0);
            $table->unsignedBigInteger('last_offset')->default(0);
            $table->timestamps();
        });

        Schema::create('processed_events', function (Blueprint $table) {
            $table->uuid('event_id')->primary();
            $table->string('event_type', 100);
            $table->uuid('correlation_id');
            $table->timestamp('processed_at');
        });
    }

    public function down(): void
    {
        Schema::dropIfExists('processed_events');
        Schema::dropIfExists('account_ledgers');
    }
};
