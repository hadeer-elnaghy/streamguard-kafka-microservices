<?php

use App\Http\Controllers\LedgerController;
use Illuminate\Support\Facades\Route;

Route::get('/ledgers', [LedgerController::class, 'index']);
Route::get('/ledgers/{accountId}', [LedgerController::class, 'show']);
