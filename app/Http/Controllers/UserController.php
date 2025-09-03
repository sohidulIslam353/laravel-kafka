<?php

namespace App\Http\Controllers;

use App\Models\User;
use Illuminate\Http\Request;
use App\Services\KafkaService;



class UserController extends Controller
{
    public $kafka;
    public function __construct(KafkaService $kafka)
    {
        $this->kafka = $kafka;
    }
    public function store(Request $request)
    {
        $user = [
            'id' => 1,
            'name' => 'Sohidul Islam',
            'email' => 'sohidul@example.com',
            'password' => bcrypt('password'),
            'email_verified_at' => now(),
        ];

        $this->kafka->send('user-create', json_encode($user), 'user-create');

        return 'Message sent!';
    }
}
