<?php

use App\Http\Controllers\FraudAlertController;
use Illuminate\Support\Facades\Route;

Route::get('/alerts', [FraudAlertController::class, 'index']);
