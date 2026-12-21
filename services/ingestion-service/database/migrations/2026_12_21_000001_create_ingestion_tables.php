<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration {
    public function up(): void
    {
        Schema::create('transactions', function (Blueprint $table) {
            $table->id();
            $table->uuid('event_id')->unique();
            $table->string('account_id', 64)->index();
            $table->string('type', 16); // deposit | withdraw
            $table->unsignedBigInteger('amount_cents');
            $table->string('merchant', 120)->nullable();
            $table->uuid('correlation_id')->index();
            $table->timestamps();
        });

        Schema::create('outbox_messages', function (Blueprint $table) {
            $table->id();
            $table->uuid('event_id')->unique();
            $table->string('topic', 100);
            $table->string('partition_key', 64);
            $table->string('event_type', 100);
            $table->uuid('correlation_id');
            $table->json('payload');
            $table->timestamp('published_at')->nullable()->index();
            $table->timestamps();
        });
    }

    public function down(): void
    {
        Schema::dropIfExists('outbox_messages');
        Schema::dropIfExists('transactions');
    }
};
