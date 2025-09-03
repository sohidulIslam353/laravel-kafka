<?php

namespace App\Http\Controllers;

use App\Models\User;
use Illuminate\Http\Request;
use App\Services\KafkaService;
use AvroSchema;
use AvroDataIOWriter;
use AvroIODatumWriter;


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

        // // Avro Schema load
        // $schema = AvroSchema::parse(file_get_contents(storage_path('schemas/user.avsc')));
        // // Serialize user data into Avro binary
        // $stream = fopen('php://memory', 'w+');
        // $writer = new AvroDataIOWriter($stream, new AvroIODatumWriter(), $schema);
        // $writer->append($user);
        // $writer->close();
        // rewind($stream);
        // $avroData = stream_get_contents($stream);
        //$this->kafka->send('user-create', json_encode($avroData), 'user-create');


        $this->kafka->send('user-create', json_encode($user), 'user-create');

        return 'User Created Event Published!';
    }
}
