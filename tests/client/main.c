// xrce-test-client drives the eProsima Micro XRCE-DDS Client against a
// DDS-XRCE agent over IPv4 UDP. See README.md for usage and the sample layout.

#define _POSIX_C_SOURCE 200809L

#include <uxr/client/client.h>
#include <uxr/client/util/ping.h>
#include <ucdr/microcdr.h>

#include <arpa/inet.h>
#include <errno.h>
#include <inttypes.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define PROGRAM "xrce-test-client"
#define EXIT_USAGE 2

#define STREAM_HISTORY 4
#define STREAM_BUFFER_SIZE (UXR_CONFIG_UDP_TRANSPORT_MTU * STREAM_HISTORY)
#define SAMPLE_SIZE 16
#define MAX_TOPIC_LENGTH 255
#define MAX_COUNT 1000000

#define PARTICIPANT_XML \
    "<dds><participant><rtps><name>xrce_test_client</name></rtps></participant></dds>"
#define TYPE_NAME "xrce_go::msg::dds_::Sample_"

#define USAGE_LINE "usage: " PROGRAM " [options] ping|sync|publish HOST PORT\n"

static const char usage_text[] =
        USAGE_LINE
        "\n"
        "Runs the eProsima Micro XRCE-DDS Client against the DDS-XRCE agent at the\n"
        "IPv4 UDP address HOST:PORT.\n"
        "\n"
        "  ping     send session-less GET_INFO pings until the agent replies\n"
        "  sync     create a session and synchronise time with the agent\n"
        "  publish  create a session, participant, topic, publisher and data writer,\n"
        "           then publish COUNT samples best-effort\n"
        "\n"
        "options:\n"
        "  -k KEY       nonzero 32-bit client key (default 0x12345678)\n"
        "  -t TOPIC     topic name (default rt/xrce_go/sample)\n"
        "  -n COUNT     samples to publish, 1-1000000 (default 10)\n"
        "  -i MS        interval between samples (default 10)\n"
        "  -a ATTEMPTS  attempts to ping, create and delete the session, 1-255 (default 3)\n"
        "  -w MS        timeout for each ping attempt, entity status and time sync (default 1000)\n"
        "  -r           also set up a data reader and replier (publish only)\n"
        "  -h           show this help\n";

struct options
{
    const char* command;
    const char* host;
    const char* port;
    uint32_t key;
    const char* topic;
    uint32_t count;
    int interval_ms;
    uint8_t attempts;
    int timeout_ms;
    bool readers;
};

static void fail(
        const char* format,
        ...)
{
    va_list args;
    va_start(args, format);
    fputs(PROGRAM ": ", stderr);
    vfprintf(stderr, format, args);
    fputc('\n', stderr);
    va_end(args);
}

static int usage_error(
        const char* format,
        ...)
{
    va_list args;
    va_start(args, format);
    fputs(PROGRAM ": ", stderr);
    vfprintf(stderr, format, args);
    fputc('\n', stderr);
    va_end(args);
    fputs(USAGE_LINE "Run " PROGRAM " -h for help.\n", stderr);
    return EXIT_USAGE;
}

// parse_number accepts an unsigned integer no larger than max. Base 0 also
// accepts hexadecimal with a 0x prefix.
static bool parse_number(
        const char* text,
        int base,
        unsigned long max,
        unsigned long* value)
{
    if (text[0] < '0' || text[0] > '9')
    {
        return false;
    }
    char* end;
    errno = 0;
    unsigned long v = strtoul(text, &end, base);
    if (errno != 0 || *end != '\0' || v > max)
    {
        return false;
    }
    *value = v;
    return true;
}

// parse_options returns -1 to continue, or the exit status.
static int parse_options(
        int argc,
        char** argv,
        struct options* opt)
{
    *opt = (struct options){
        .key = 0x12345678,
        .topic = "rt/xrce_go/sample",
        .count = 10,
        .interval_ms = 10,
        .attempts = 3,
        .timeout_ms = 1000,
    };

    unsigned long v;
    int c;
    opterr = 0;
    while ((c = getopt(argc, argv, ":k:t:n:i:a:w:rh")) != -1)
    {
        switch (c)
        {
            case 'k':
                if (!parse_number(optarg, 0, UINT32_MAX, &v) || v == 0)
                {
                    return usage_error("invalid client key %s", optarg);
                }
                opt->key = (uint32_t) v;
                break;
            case 't':
                if (optarg[0] == '\0' || strlen(optarg) > MAX_TOPIC_LENGTH)
                {
                    return usage_error("topic must be 1-%d characters", MAX_TOPIC_LENGTH);
                }
                opt->topic = optarg;
                break;
            case 'n':
                if (!parse_number(optarg, 10, MAX_COUNT, &v) || v == 0)
                {
                    return usage_error("invalid count %s", optarg);
                }
                opt->count = (uint32_t) v;
                break;
            case 'i':
                if (!parse_number(optarg, 10, 3600000, &v))
                {
                    return usage_error("invalid interval %s", optarg);
                }
                opt->interval_ms = (int) v;
                break;
            case 'a':
                if (!parse_number(optarg, 10, UINT8_MAX, &v) || v == 0)
                {
                    return usage_error("invalid attempts %s", optarg);
                }
                opt->attempts = (uint8_t) v;
                break;
            case 'w':
                if (!parse_number(optarg, 10, 3600000, &v) || v == 0)
                {
                    return usage_error("invalid timeout %s", optarg);
                }
                opt->timeout_ms = (int) v;
                break;
            case 'r':
                opt->readers = true;
                break;
            case 'h':
                fputs(usage_text, stdout);
                return EXIT_SUCCESS;
            case ':':
                return usage_error("option -%c needs a value", optopt);
            default:
                return usage_error("unknown option -%c", optopt);
        }
    }

    if (argc - optind != 3)
    {
        return usage_error("expected a command, HOST and PORT");
    }
    opt->command = argv[optind];
    opt->host = argv[optind + 1];
    opt->port = argv[optind + 2];

    if (strcmp(opt->command, "ping") != 0 && strcmp(opt->command, "sync") != 0 &&
            strcmp(opt->command, "publish") != 0)
    {
        return usage_error("unknown command %s", opt->command);
    }
    if (opt->readers && strcmp(opt->command, "publish") != 0)
    {
        return usage_error("-r requires publish");
    }
    struct in_addr addr;
    if (inet_pton(AF_INET, opt->host, &addr) != 1)
    {
        return usage_error("HOST %s is not an IPv4 address", opt->host);
    }
    if (!parse_number(opt->port, 10, 65535, &v) || v == 0)
    {
        return usage_error("invalid PORT %s", opt->port);
    }
    return -1;
}

static const char* describe_status(
        uint8_t status)
{
    switch (status)
    {
        case UXR_STATUS_OK:
            return "ok";
        case UXR_STATUS_OK_MATCHED:
            return "ok-matched";
        case UXR_STATUS_ERR_DDS_ERROR:
            return "dds-error";
        case UXR_STATUS_ERR_MISMATCH:
            return "mismatch";
        case UXR_STATUS_ERR_ALREADY_EXISTS:
            return "already-exists";
        case UXR_STATUS_ERR_DENIED:
            return "denied";
        case UXR_STATUS_ERR_UNKNOWN_REFERENCE:
            return "unknown-reference";
        case UXR_STATUS_ERR_INVALID_DATA:
            return "invalid-data";
        case UXR_STATUS_ERR_INCOMPATIBLE:
            return "incompatible";
        case UXR_STATUS_ERR_RESOURCES:
            return "resources";
        case UXR_STATUS_NONE:
            return "no-reply";
        default:
            return "unknown";
    }
}

static const char* plural(
        unsigned n)
{
    return n == 1 ? "" : "s";
}

static int run_ping(
        uxrUDPTransport* transport,
        const struct options* opt)
{
    if (!uxr_ping_agent_attempts(&transport->comm, opt->timeout_ms, opt->attempts))
    {
        fail("ping: no reply from agent at %s:%s after %u attempt%s of %d ms",
                opt->host, opt->port, opt->attempts, plural(opt->attempts), opt->timeout_ms);
        return EXIT_FAILURE;
    }
    printf("ping ok\n");
    return EXIT_SUCCESS;
}

static int run_sync(
        uxrSession* session,
        const struct options* opt)
{
    if (!uxr_sync_session(session, opt->timeout_ms))
    {
        fail("time sync: no reply from agent within %d ms", opt->timeout_ms);
        return EXIT_FAILURE;
    }
    printf("time synced offset_ns=%" PRId64 "\n", session->time_offset);
    return EXIT_SUCCESS;
}

static bool serialize_sample(
        ucdrBuffer* ub,
        uint32_t sequence)
{
    (void) ucdr_serialize_uint64_t(ub, (uint64_t) sequence * 1000u);
    (void) ucdr_serialize_uint32_t(ub, sequence);
    (void) ucdr_serialize_float(ub, (float) sequence * 0.25f);
    return !ub->error;
}

// Exercise the control traffic for a client that also subscribes and
// offers a service. The agent need not send any application data back.
static bool setup_readers(
        uxrSession* session,
        uxrStreamId out,
        uxrStreamId in,
        uxrObjectId participant,
        uxrObjectId topic,
        uxrQoS_t qos,
        int timeout_ms)
{
    uxrObjectId subscriber = uxr_object_id(1, UXR_SUBSCRIBER_ID);
    uxrObjectId reader = uxr_object_id(1, UXR_DATAREADER_ID);
    uxrObjectId replier = uxr_object_id(1, UXR_REPLIER_ID);
    uint16_t requests[3];
    requests[0] = uxr_buffer_create_subscriber_bin(session, out, subscriber, participant, UXR_REPLACE);
    requests[1] = uxr_buffer_create_datareader_bin(session, out, reader, subscriber, topic, qos, UXR_REPLACE);
    qos.durability = UXR_DURABILITY_PERSISTENT;
    qos.reliability = UXR_RELIABILITY_RELIABLE;
    requests[2] = uxr_buffer_create_replier_bin(session, out, replier, participant,
                    "echo", TYPE_NAME, TYPE_NAME, "rq/echoRequest", "rr/echoReply", qos, UXR_REPLACE);
    uint8_t status[3];
    if (requests[0] == UXR_INVALID_REQUEST_ID || requests[1] == UXR_INVALID_REQUEST_ID ||
            requests[2] == UXR_INVALID_REQUEST_ID)
    {
        fail("create readers: request does not fit the reliable stream");
        return false;
    }
    if (!uxr_run_session_until_all_status(session, timeout_ms, requests, status, 3))
    {
        fail("create readers: subscriber=%s datareader=%s replier=%s", describe_status(status[0]),
                describe_status(status[1]), describe_status(status[2]));
        return false;
    }
    uxrDeliveryControl control = {.max_samples = UXR_MAX_SAMPLES_UNLIMITED};
    if (uxr_buffer_request_data(session, out, reader, in, &control) == UXR_INVALID_REQUEST_ID ||
            uxr_buffer_request_data(session, out, replier, in, &control) == UXR_INVALID_REQUEST_ID ||
            !uxr_run_session_until_confirm_delivery(session, timeout_ms))
    {
        fail("READ_DATA: delivery not confirmed");
        return false;
    }
    return true;
}

static int run_publish(
        uxrSession* session,
        const struct options* opt)
{
    static uint8_t reliable_out_buffer[STREAM_BUFFER_SIZE];
    static uint8_t reliable_in_buffer[STREAM_BUFFER_SIZE];
    static uint8_t best_effort_out_buffer[STREAM_BUFFER_SIZE];

    uxrStreamId reliable_out = uxr_create_output_reliable_stream(session, reliable_out_buffer,
                    STREAM_BUFFER_SIZE, STREAM_HISTORY);
    uxrStreamId best_effort_out = uxr_create_output_best_effort_stream(session, best_effort_out_buffer,
                    STREAM_BUFFER_SIZE);
    (void) uxr_create_input_reliable_stream(session, reliable_in_buffer, STREAM_BUFFER_SIZE, STREAM_HISTORY);
    uxrStreamId best_effort_in = uxr_create_input_best_effort_stream(session);

    uxrObjectId participant_id = uxr_object_id(0x01, UXR_PARTICIPANT_ID);
    uxrObjectId topic_id = uxr_object_id(0x01, UXR_TOPIC_ID);
    uxrObjectId publisher_id = uxr_object_id(0x01, UXR_PUBLISHER_ID);
    uxrObjectId datawriter_id = uxr_object_id(0x01, UXR_DATAWRITER_ID);
    uxrQoS_t qos = {
        .durability = UXR_DURABILITY_VOLATILE,
        .reliability = UXR_RELIABILITY_BEST_EFFORT,
        .history = UXR_HISTORY_KEEP_LAST,
        .depth = 1,
    };

    static const char* const names[] = {
        "participant", "topic", "publisher", "datawriter"
    };
    // Initializer-list evaluation order is unspecified, and each call appends
    // to the reliable stream, so buffer the requests in separate statements.
    uint16_t requests[4];
    requests[0] = uxr_buffer_create_participant_xml(session, reliable_out, participant_id, 0, PARTICIPANT_XML,
                    UXR_REPLACE);
    requests[1] = uxr_buffer_create_topic_bin(session, reliable_out, topic_id, participant_id, opt->topic,
                    TYPE_NAME, UXR_REPLACE);
    requests[2] = uxr_buffer_create_publisher_bin(session, reliable_out, publisher_id, participant_id,
                    UXR_REPLACE);
    requests[3] = uxr_buffer_create_datawriter_bin(session, reliable_out, datawriter_id, publisher_id, topic_id,
                    qos, UXR_REPLACE);
    for (size_t i = 0; i < 4; ++i)
    {
        if (requests[i] == UXR_INVALID_REQUEST_ID)
        {
            fail("create entities: %s request does not fit the reliable stream", names[i]);
            return EXIT_FAILURE;
        }
    }

    uint8_t status[4];
    if (!uxr_run_session_until_all_status(session, opt->timeout_ms, requests, status, 4))
    {
        fail("create entities: %s=%s %s=%s %s=%s %s=%s",
                names[0], describe_status(status[0]), names[1], describe_status(status[1]),
                names[2], describe_status(status[2]), names[3], describe_status(status[3]));
        return EXIT_FAILURE;
    }
    printf("entities created topic=%s type=%s\n", opt->topic, TYPE_NAME);

    if (opt->readers && !setup_readers(session, reliable_out, best_effort_in, participant_id, topic_id, qos,
                    opt->timeout_ms))
    {
        return EXIT_FAILURE;
    }

    for (uint32_t sequence = 1; sequence <= opt->count; ++sequence)
    {
        ucdrBuffer ub;
        if (uxr_prepare_output_stream(session, best_effort_out, datawriter_id, &ub, SAMPLE_SIZE) ==
                UXR_INVALID_REQUEST_ID || !serialize_sample(&ub, sequence))
        {
            fail("publish: cannot write sample %" PRIu32 " to the best-effort stream", sequence);
            return EXIT_FAILURE;
        }
        (void) uxr_run_session_timeout(session, opt->interval_ms);
    }
    printf("published count=%" PRIu32 "\n", opt->count);
    return EXIT_SUCCESS;
}

static int run_session(
        uxrUDPTransport* transport,
        const struct options* opt)
{
    uxrSession session;
    uxr_init_session(&session, &transport->comm, opt->key);
    if (!uxr_create_session_retries(&session, opt->attempts))
    {
        if (session.info.last_requested_status == UXR_STATUS_NONE)
        {
            fail("create session: no reply from agent at %s:%s after %u attempt%s",
                    opt->host, opt->port, opt->attempts, plural(opt->attempts));
        }
        else
        {
            fail("create session: agent replied %s",
                    describe_status(session.info.last_requested_status));
        }
        return EXIT_FAILURE;
    }
    printf("session created key=0x%08" PRIx32 "\n", opt->key);

    int status = strcmp(opt->command, "sync") == 0 ? run_sync(&session, opt) : run_publish(&session, opt);

    if (!uxr_delete_session_retries(&session, opt->attempts))
    {
        fail("delete session: %s", session.info.last_requested_status == UXR_STATUS_NONE ?
                "no reply from agent" : describe_status(session.info.last_requested_status));
        return EXIT_FAILURE;
    }
    printf("session deleted\n");
    return status;
}

int main(
        int argc,
        char** argv)
{
    struct options opt;
    int status = parse_options(argc, argv, &opt);
    if (status >= 0)
    {
        return status;
    }

    // Report progress as it happens when stdout is a pipe.
    setvbuf(stdout, NULL, _IOLBF, 0);

    uxrUDPTransport transport;
    if (!uxr_init_udp_transport(&transport, UXR_IPv4, opt.host, opt.port))
    {
        fail("cannot open UDP transport to %s:%s", opt.host, opt.port);
        return EXIT_FAILURE;
    }

    status = strcmp(opt.command, "ping") == 0 ? run_ping(&transport, &opt) : run_session(&transport, &opt);

    uxr_close_udp_transport(&transport);
    return status;
}
