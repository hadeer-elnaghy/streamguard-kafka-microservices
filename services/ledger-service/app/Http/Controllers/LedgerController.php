<?php

namespace App\Http\Controllers;

use Illuminate\Http\JsonResponse;
use Illuminate\Support\Facades\DB;

class LedgerController
{
    public function index(): JsonResponse
    {
        return response()->json(DB::table('account_ledgers')->orderBy('account_id')->get());
    }

    public function show(string $accountId): JsonResponse
    {
        $row = DB::table('account_ledgers')->where('account_id', $accountId)->first();
        if (!$row) {
            return response()->json(['error' => 'Account not found'], 404);
        }
        return response()->json($row);
    }
}
