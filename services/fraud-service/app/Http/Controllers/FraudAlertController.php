<?php

namespace App\Http\Controllers;

use Illuminate\Http\JsonResponse;
use Illuminate\Support\Facades\DB;

class FraudAlertController
{
    public function index(): JsonResponse
    {
        return response()->json(DB::table('fraud_alerts')->orderByDesc('id')->limit(100)->get());
    }
}
