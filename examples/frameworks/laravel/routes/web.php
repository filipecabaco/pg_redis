<?php

use Illuminate\Http\Request;
use Illuminate\Support\Facades\Route;

// A visit counter kept in the session, which the redis driver stores.
Route::get('/visits', function (Request $request) {
    $count = $request->session()->get('count', 0) + 1;
    $request->session()->put('count', $count);

    return ['count' => $count, 'id' => $request->session()->getId()];
});

Route::get('/logout', function (Request $request) {
    $old = $request->session()->getId();
    $request->session()->invalidate();

    return ['old' => $old, 'new' => $request->session()->getId()];
});
