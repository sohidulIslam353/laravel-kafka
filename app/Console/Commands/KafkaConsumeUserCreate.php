<?php

namespace App\Console\Commands;

use App\Mail\WelcomeEmail;
use App\Services\KafkaService;
use Illuminate\Console\Command;
use Illuminate\Support\Facades\Log;
use Illuminate\Support\Facades\Mail;

class KafkaConsumeUserCreate extends Command
{
    /**
     * The name and signature of the console command.
     *
     * @var string
     */
    protected $signature = 'kafka:consume:user-create';

    /**
     * The console command description.
     *
     * @var string
     */
    protected $description = 'Consume messages from user-create topic and send welcome emails';

    protected $kafka;

    public function __construct(KafkaService $kafka)
    {
        parent::__construct();
        $this->kafka = $kafka;
    }

    /**
     * Execute the console command.
     */
    public function handle()
    {

        $topic = 'user-create';

        $this->info("Kafka consumer started for topic: {$topic}");

        // call back function
        $this->kafka->consume($topic, function ($message) {

            // // Avro binary data
            // $stream = fopen('php://memory', 'w+');
            // fwrite($stream, $message->getValue());
            // rewind($stream);

            // // Deserialize using Avro
            // $reader = new AvroDataIOReader($stream, new AvroIODatumReader());
            // $data = iterator_to_array($reader); // Avro data array
            // $user = $data[0]; // Only one record

            // if (isset($user['email'])) {
            //     Mail::to($user['email'])->send(new WelcomeEmail($user));
            //     Log::info("Welcome email sent to: " . $user['email']);
            // }

            // Normal json
            $data = json_decode($message->getValue(), true);
            if (isset($data['email'])) {
                Mail::to($data['email'])->send(new WelcomeEmail($data));
                Log::info("Welcome email sent to: " . $data['email']);
            }
        });
    }
}
