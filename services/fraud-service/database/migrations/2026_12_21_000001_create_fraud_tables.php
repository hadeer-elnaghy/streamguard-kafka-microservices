<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration {
    public function up(): void
    {
        Schema::create('fraud_alerts', function (Blueprint $table) {
            $table->id();
            $table->uuid('event_id')->index();
            $table->string('account_id', 64)->index();
            $table->string('rule', 64); // HIGH_VALUE_SPIKE | VELOCITY_SPIKE
            $table->string('severity', 16); // HIGH | CRITICAL
            $table->unsignedBigInteger('amount_cents');
            $table->string('details');
            $table->uuid('correlation_id')->index();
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
        Schema::dropIfExists('fraud_alerts');
    }
};
