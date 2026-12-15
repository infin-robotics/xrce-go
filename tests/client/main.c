// xrce-test-client drives the eProsima Micro XRCE-DDS Client against a
// DDS-XRCE agent over IPv4 UDP. See README.md for usage and the sample layout.

#define _POSIX_C_SOURCE 200809L

#include <uxr/client/client.h>
#include <uxr/client/profile/discovery/discovery.h>
#include <uxr/client/profile/transport/ip/ip.h>
#include <uxr/client/util/ping.h>
#include <ucdr/microcdr.h>

#include <arpa/inet.h>
#include <errno.h>
#include <inttypes.h>
#include <poll.h>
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

// Script mode limits: one command per line, a 12-bit object ID per entity.
#define MAX_LINE 16384
#define MAX_ARGS 128
#define MAX_OBJECT_ID 0xfff
#define MAX_NAME_LENGTH 1024
#define MAX_SAMPLE_SIZE 1024
// Each run of the session postpones the next heartbeat by the minimum
// interval, so an idle client must stay out of the session that long.
#define IDLE_MS (UXR_CONFIG_MIN_HEARTBEAT_TIME_INTERVAL + 10)

#define PARTICIPANT_XML_FORMAT \
    "<dds><participant><rtps><name>%s</name></rtps></participant></dds>"
#define PARTICIPANT_NAME "xrce_test_client"
#define TYPE_NAME "xrce_go::msg::dds_::Sample_"

#define USAGE_LINE "usage: " PROGRAM " [options] ping|discover|sync|publish|script HOST PORT\n"

static const char usage_text[] =
        USAGE_LINE
        "\n"
        "Runs the eProsima Micro XRCE-DDS Client against the DDS-XRCE agent at the\n"
        "IPv4 UDP address HOST:PORT.\n"
        "\n"
        "  ping     send session-less GET_INFO pings until the agent replies\n"
        "  discover discover agents by unicast to HOST:PORT until one reports\n"
        "           exactly that IPv4 locator\n"
        "  sync     create a session and synchronise time with the agent\n"
        "  publish  create a session, participant, topic, publisher and data writer,\n"
        "           then publish COUNT samples best-effort\n"
        "  script   run commands read from stdin, one per line (see README.md)\n"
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

struct streams
{
    uxrStreamId reliable_out;
    uxrStreamId best_effort_out;
    uxrStreamId reliable_in;
    uxrStreamId best_effort_in;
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

    if (strcmp(opt->command, "ping") != 0 && strcmp(opt->command, "discover") != 0 &&
            strcmp(opt->command, "sync") != 0 && strcmp(opt->command, "publish") != 0 &&
            strcmp(opt->command, "script") != 0)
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

struct discovery
{
    TransportLocator want;
    TransportLocator other; // the latest locator that did not match
    unsigned others;
    bool found;
};

static bool same_locator(
        const TransportLocator* a,
        const TransportLocator* b)
{
    return a->format == ADDRESS_FORMAT_MEDIUM && b->format == ADDRESS_FORMAT_MEDIUM &&
           memcmp(a->_.medium_locator.address, b->_.medium_locator.address, 4) == 0 &&
           a->_.medium_locator.locator_port == b->_.medium_locator.locator_port;
}

static bool on_agent_found(
        const TransportLocator* locator,
        void* args)
{
    struct discovery* d = args;
    if (same_locator(locator, &d->want))
    {
        d->found = true;
        return true;
    }
    d->other = *locator;
    d->others++;
    return false;
}

static void describe_locator(
        const TransportLocator* locator,
        char* text,
        size_t size)
{
    char ip[INET_ADDRSTRLEN];
    uint16_t port;
    uxrIpProtocol protocol;
    if (locator->format == ADDRESS_FORMAT_MEDIUM && uxr_locator_to_ip(locator, ip, sizeof(ip), &port, &protocol))
    {
        snprintf(text, size, "%s:%u", ip, (unsigned) port);
    }
    else
    {
        snprintf(text, size, "a locator of format %u", (unsigned) locator->format);
    }
}

// run_discover succeeds only when an agent reports exactly HOST:PORT.
static int run_discover(
        const struct options* opt)
{
    struct discovery d = {
        .found = false
    };
    unsigned long port = 0;
    (void) parse_number(opt->port, 10, 65535, &port); // validated by parse_options
    if (!uxr_ip_to_locator(opt->host, (uint16_t) port, UXR_IPv4, &d.want))
    {
        fail("discover: cannot make a locator for %s:%s", opt->host, opt->port);
        return EXIT_FAILURE;
    }
    uxr_discovery_agents(opt->attempts, opt->timeout_ms, on_agent_found, &d, &d.want, 1);
    if (d.found)
    {
        printf("agent found %s:%s\n", opt->host, opt->port);
        return EXIT_SUCCESS;
    }
    if (d.others > 0)
    {
        char other[64];
        describe_locator(&d.other, other, sizeof(other));
        fail("discover: agent at %s:%s reported %s, not its own address", opt->host, opt->port, other);
    }
    else
    {
        fail("discover: no reply from agent at %s:%s after %u attempt%s of %d ms",
                opt->host, opt->port, opt->attempts, plural(opt->attempts), opt->timeout_ms);
    }
    return EXIT_FAILURE;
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

// open_session creates a session, reporting why it could not.
static bool open_session(
        uxrSession* session,
        uxrUDPTransport* transport,
        const struct options* opt)
{
    uxr_init_session(session, &transport->comm, opt->key);
    if (uxr_create_session_retries(session, opt->attempts))
    {
        return true;
    }
    if (session->info.last_requested_status == UXR_STATUS_NONE)
    {
        fail("create session: no reply from agent at %s:%s after %u attempt%s",
                opt->host, opt->port, opt->attempts, plural(opt->attempts));
    }
    else
    {
        fail("create session: agent replied %s", describe_status(session->info.last_requested_status));
    }
    return false;
}

static bool close_session(
        uxrSession* session,
        const struct options* opt)
{
    if (uxr_delete_session_retries(session, opt->attempts))
    {
        return true;
    }
    fail("delete session: %s", session->info.last_requested_status == UXR_STATUS_NONE ?
            "no reply from agent" : describe_status(session->info.last_requested_status));
    return false;
}

// create_streams opens the four streams PX4 opens, in the same order. A
// process has one session at a time, so the buffers are shared.
static struct streams create_streams(
        uxrSession* session)
{
    static uint8_t reliable_out_buffer[STREAM_BUFFER_SIZE];
    static uint8_t reliable_in_buffer[STREAM_BUFFER_SIZE];
    static uint8_t best_effort_out_buffer[STREAM_BUFFER_SIZE];

    struct streams s;
    s.reliable_out = uxr_create_output_reliable_stream(session, reliable_out_buffer, STREAM_BUFFER_SIZE,
                    STREAM_HISTORY);
    s.best_effort_out = uxr_create_output_best_effort_stream(session, best_effort_out_buffer, STREAM_BUFFER_SIZE);
    s.reliable_in = uxr_create_input_reliable_stream(session, reliable_in_buffer, STREAM_BUFFER_SIZE,
                    STREAM_HISTORY);
    s.best_effort_in = uxr_create_input_best_effort_stream(session);
    return s;
}

static uint16_t buffer_participant(
        uxrSession* session,
        uxrStreamId out,
        const char* name)
{
    char xml[sizeof(PARTICIPANT_XML_FORMAT) + MAX_NAME_LENGTH];
    int n = snprintf(xml, sizeof(xml), PARTICIPANT_XML_FORMAT, name);
    if (n < 0 || (size_t) n >= sizeof(xml))
    {
        return UXR_INVALID_REQUEST_ID;
    }
    return uxr_buffer_create_participant_xml(session, out, uxr_object_id(1, UXR_PARTICIPANT_ID), 0, xml,
                   UXR_REPLACE);
}

// buffer_writer appends the creation of a topic, a publisher and a data
// writer that share one object ID, as PX4 does for each topic it sends.
// Each call appends to the reliable stream, so the order is explicit.
static void buffer_writer(
        uxrSession* session,
        uxrStreamId out,
        uint16_t id,
        const char* topic,
        const char* type,
        uxrQoS_t qos,
        uint16_t requests[3])
{
    uxrObjectId participant = uxr_object_id(1, UXR_PARTICIPANT_ID);
    uxrObjectId topic_id = uxr_object_id(id, UXR_TOPIC_ID);
    uxrObjectId publisher = uxr_object_id(id, UXR_PUBLISHER_ID);
    requests[0] = uxr_buffer_create_topic_bin(session, out, topic_id, participant, topic, type, UXR_REPLACE);
    requests[1] = uxr_buffer_create_publisher_bin(session, out, publisher, participant, UXR_REPLACE);
    requests[2] = uxr_buffer_create_datawriter_bin(session, out, uxr_object_id(id, UXR_DATAWRITER_ID), publisher,
                    topic_id, qos, UXR_REPLACE);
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
    struct streams streams = create_streams(session);
    uxrObjectId participant_id = uxr_object_id(0x01, UXR_PARTICIPANT_ID);
    uxrObjectId topic_id = uxr_object_id(0x01, UXR_TOPIC_ID);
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
    uint16_t requests[4];
    requests[0] = buffer_participant(session, streams.reliable_out, PARTICIPANT_NAME);
    buffer_writer(session, streams.reliable_out, 0x01, opt->topic, TYPE_NAME, qos, requests + 1);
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

    if (opt->readers && !setup_readers(session, streams.reliable_out, streams.best_effort_in, participant_id,
            topic_id, qos, opt->timeout_ms))
    {
        return EXIT_FAILURE;
    }

    for (uint32_t sequence = 1; sequence <= opt->count; ++sequence)
    {
        ucdrBuffer ub;
        if (uxr_prepare_output_stream(session, streams.best_effort_out, datawriter_id, &ub, SAMPLE_SIZE) ==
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
    if (!open_session(&session, transport, opt))
    {
        return EXIT_FAILURE;
    }
    printf("session created key=0x%08" PRIx32 "\n", opt->key);

    int status = strcmp(opt->command, "sync") == 0 ? run_sync(&session, opt) : run_publish(&session, opt);

    if (!close_session(&session, opt))
    {
        return EXIT_FAILURE;
    }
    printf("session deleted\n");
    return status;
}

// Script mode. Each command line gets exactly one reply line on stdout,
// "ok COMMAND ..." or "err COMMAND: DETAIL". Diagnostics go to stderr.
struct script
{
    uxrUDPTransport* transport;
    const struct options* opt;
    uxrSession session;
    struct streams streams;
    bool open;
    bool quit;
};

static bool parse_id(
        const char* text,
        uint16_t* id)
{
    unsigned long v;
    if (!parse_number(text, 0, MAX_OBJECT_ID, &v) || v == 0)
    {
        return false;
    }
    *id = (uint16_t) v;
    return true;
}

static int hex_digit(
        char c)
{
    if (c >= '0' && c <= '9')
    {
        return c - '0';
    }
    if (c >= 'a' && c <= 'f')
    {
        return c - 'a' + 10;
    }
    if (c >= 'A' && c <= 'F')
    {
        return c - 'A' + 10;
    }
    return -1;
}

// decode_sample parses ID:HEX, decoding HEX in place.
static bool decode_sample(
        char* text,
        uint16_t* id,
        uint8_t** data,
        size_t* size)
{
    char* hex = strchr(text, ':');
    if (hex == NULL)
    {
        return false;
    }
    *hex++ = '\0';
    size_t n = strlen(hex);
    if (!parse_id(text, id) || n == 0 || n % 2 != 0 || n / 2 > MAX_SAMPLE_SIZE)
    {
        return false;
    }
    uint8_t* out = (uint8_t*) hex;
    for (size_t i = 0; i < n / 2; ++i)
    {
        int hi = hex_digit(hex[2 * i]);
        int lo = hex_digit(hex[2 * i + 1]);
        if (hi < 0 || lo < 0)
        {
            return false;
        }
        out[i] = (uint8_t) (hi << 4 | lo);
    }
    *data = out;
    *size = n / 2;
    return true;
}

// reply_status reports the statuses of the named requests.
static void reply_status(
        const char* command,
        bool ok,
        const char* const* names,
        const uint8_t* status,
        size_t n)
{
    printf("%s %s%s", ok ? "ok" : "err", command, ok ? "" : ":");
    for (size_t i = 0; i < n; ++i)
    {
        printf(" %s=%s", names[i], describe_status(status[i]));
    }
    putchar('\n');
}

static void script_participant(
        struct script* s,
        const char* name)
{
    if (strlen(name) > MAX_NAME_LENGTH)
    {
        printf("err participant: name longer than %d bytes\n", MAX_NAME_LENGTH);
        return;
    }
    static const char* const names[] = {
        "participant"
    };
    uint16_t request = buffer_participant(&s->session, s->streams.reliable_out, name);
    uint8_t status;
    bool ok = uxr_run_session_until_all_status(&s->session, s->opt->timeout_ms, &request, &status, 1);
    reply_status("participant", ok, names, &status, 1);
}

// script_writer creates a writer group with the QoS PX4 gives every topic
// it sends, waiting for its three statuses.
static void script_writer(
        struct script* s,
        uint16_t id,
        const char* topic,
        const char* type)
{
    static const char* const names[] = {
        "topic", "publisher", "datawriter"
    };
    uxrQoS_t qos = {
        .durability = UXR_DURABILITY_TRANSIENT_LOCAL,
        .reliability = UXR_RELIABILITY_BEST_EFFORT,
        .history = UXR_HISTORY_KEEP_LAST,
        .depth = 0,
    };
    uint16_t requests[3];
    uint8_t status[3];
    buffer_writer(&s->session, s->streams.reliable_out, id, topic, type, qos, requests);
    bool ok = uxr_run_session_until_all_status(&s->session, s->opt->timeout_ms, requests, status, 3);
    reply_status("writer", ok, names, status, 3);
}

// script_reader creates a topic, subscriber and data reader, then buffers
// READ_DATA on the best-effort input stream without waiting, as PX4 does.
static void script_reader(
        struct script* s,
        uint16_t id,
        const char* topic,
        const char* type)
{
    static const char* const names[] = {
        "topic", "subscriber", "datareader"
    };
    uxrQoS_t qos = {
        .durability = UXR_DURABILITY_VOLATILE,
        .reliability = UXR_RELIABILITY_BEST_EFFORT,
        .history = UXR_HISTORY_KEEP_LAST,
        .depth = 1,
    };
    uxrStreamId out = s->streams.reliable_out;
    uxrObjectId participant = uxr_object_id(1, UXR_PARTICIPANT_ID);
    uxrObjectId topic_id = uxr_object_id(id, UXR_TOPIC_ID);
    uxrObjectId subscriber = uxr_object_id(id, UXR_SUBSCRIBER_ID);
    uxrObjectId reader = uxr_object_id(id, UXR_DATAREADER_ID);
    uint16_t requests[3];
    uint8_t status[3];
    requests[0] = uxr_buffer_create_topic_bin(&s->session, out, topic_id, participant, topic, type, UXR_REPLACE);
    requests[1] = uxr_buffer_create_subscriber_bin(&s->session, out, subscriber, participant, UXR_REPLACE);
    requests[2] = uxr_buffer_create_datareader_bin(&s->session, out, reader, subscriber, topic_id, qos,
                    UXR_REPLACE);
    bool ok = uxr_run_session_until_all_status(&s->session, s->opt->timeout_ms, requests, status, 3);
    uxrDeliveryControl control = {.max_samples = UXR_MAX_SAMPLES_UNLIMITED};
    if (ok && uxr_buffer_request_data(&s->session, out, reader, s->streams.best_effort_in, &control) ==
            UXR_INVALID_REQUEST_ID)
    {
        printf("err reader: READ_DATA does not fit the reliable stream\n");
        return;
    }
    reply_status("reader", ok, names, status, 3);
}

// script_replier creates a replier with PX4's service QoS, then buffers
// READ_DATA on the reliable input stream without waiting.
static void script_replier(
        struct script* s,
        uint16_t id,
        char** args)
{
    static const char* const names[] = {
        "replier"
    };
    uxrQoS_t qos = {
        .durability = UXR_DURABILITY_PERSISTENT,
        .reliability = UXR_RELIABILITY_RELIABLE,
        .history = UXR_HISTORY_KEEP_LAST,
        .depth = 1,
    };
    uxrStreamId out = s->streams.reliable_out;
    uxrObjectId replier = uxr_object_id(id, UXR_REPLIER_ID);
    uint16_t request = uxr_buffer_create_replier_bin(&s->session, out, replier,
                    uxr_object_id(1, UXR_PARTICIPANT_ID), args[0], args[1], args[2], args[3], args[4], qos,
                    UXR_REPLACE);
    uint8_t status;
    bool ok = uxr_run_session_until_all_status(&s->session, s->opt->timeout_ms, &request, &status, 1);
    uxrDeliveryControl control = {.max_samples = UXR_MAX_SAMPLES_UNLIMITED};
    if (ok && uxr_buffer_request_data(&s->session, out, replier, s->streams.reliable_in, &control) ==
            UXR_INVALID_REQUEST_ID)
    {
        printf("err replier: READ_DATA does not fit the reliable stream\n");
        return;
    }
    reply_status("replier", ok, names, &status, 1);
}

// script_write buffers every sample on the best-effort stream, flushing
// early only when the buffer is full as PX4 does, then flushes once.
static void script_write(
        struct script* s,
        int argc,
        char** argv)
{
    uint16_t ids[MAX_ARGS];
    uint8_t* data[MAX_ARGS];
    size_t sizes[MAX_ARGS];
    for (int i = 0; i < argc; ++i)
    {
        if (!decode_sample(argv[i], &ids[i], &data[i], &sizes[i]))
        {
            printf("err write: sample %d is not ID:HEX with 1-%d bytes\n", i + 1, MAX_SAMPLE_SIZE);
            return;
        }
    }
    for (int i = 0; i < argc; ++i)
    {
        uxrObjectId writer = uxr_object_id(ids[i], UXR_DATAWRITER_ID);
        ucdrBuffer ub;
        uint16_t request = uxr_prepare_output_stream(&s->session, s->streams.best_effort_out, writer, &ub,
                        (uint32_t) sizes[i]);
        if (request == UXR_INVALID_REQUEST_ID)
        {
            uxr_flash_output_streams(&s->session);
            request = uxr_prepare_output_stream(&s->session, s->streams.best_effort_out, writer, &ub,
                            (uint32_t) sizes[i]);
        }
        if (request == UXR_INVALID_REQUEST_ID || !ucdr_serialize_array_uint8_t(&ub, data[i], sizes[i]))
        {
            printf("err write: sample %d does not fit the best-effort stream\n", i + 1);
            return;
        }
    }
    uxr_flash_output_streams(&s->session);
    printf("ok write %d\n", argc);
}

// arity reports whether a command has between min and max arguments.
static bool arity(
        const char* command,
        int argc,
        int min,
        int max)
{
    if (argc >= min && argc <= max)
    {
        return true;
    }
    printf("err %s: expected %d-%d arguments\n", command, min, max);
    return false;
}

static void script_command(
        struct script* s,
        char* line)
{
    char* argv[MAX_ARGS + 1];
    int argc = 0;
    char* save = NULL;
    for (char* token = strtok_r(line, " \t\r", &save); token != NULL; token = strtok_r(NULL, " \t\r", &save))
    {
        if (argc == MAX_ARGS + 1)
        {
            printf("err %s: more than %d arguments\n", argv[0], MAX_ARGS);
            return;
        }
        argv[argc++] = token;
    }
    if (argc == 0)
    {
        printf("err usage: empty command\n");
        return;
    }

    const char* command = argv[0];
    uint16_t id = 0;
    bool session_command = strcmp(command, "participant") == 0 || strcmp(command, "sync") == 0 ||
            strcmp(command, "writer") == 0 || strcmp(command, "reader") == 0 ||
            strcmp(command, "replier") == 0 || strcmp(command, "write") == 0;
    if (session_command && !s->open)
    {
        printf("err %s: no session\n", command);
        return;
    }
    if ((strcmp(command, "writer") == 0 || strcmp(command, "reader") == 0 || strcmp(command, "replier") == 0) &&
            argc > 1 && !parse_id(argv[1], &id))
    {
        printf("err %s: invalid object ID %s\n", command, argv[1]);
        return;
    }

    if (strcmp(command, "ping") == 0)
    {
        if (!arity(command, argc - 1, 0, 0))
        {
            return;
        }
        // Before a session, ping without one; afterwards, inside it.
        bool ok = s->open ?
                uxr_ping_agent_session(&s->session, s->opt->timeout_ms, s->opt->attempts) :
                uxr_ping_agent_attempts(&s->transport->comm, s->opt->timeout_ms, s->opt->attempts);
        printf(ok ? "ok ping\n" : "err ping: no reply\n");
    }
    else if (strcmp(command, "session") == 0)
    {
        if (!arity(command, argc - 1, 0, 0))
        {
            return;
        }
        if (s->open)
        {
            printf("err session: already open\n");
            return;
        }
        if (!open_session(&s->session, s->transport, s->opt))
        {
            printf("err session: %s\n", describe_status(s->session.info.last_requested_status));
            return;
        }
        s->streams = create_streams(&s->session);
        s->open = true;
        printf("ok session\n");
    }
    else if (strcmp(command, "participant") == 0)
    {
        if (arity(command, argc - 1, 1, 1))
        {
            script_participant(s, argv[1]);
        }
    }
    else if (strcmp(command, "sync") == 0)
    {
        if (arity(command, argc - 1, 0, 0))
        {
            printf(uxr_sync_session(&s->session, s->opt->timeout_ms) ? "ok sync\n" : "err sync: no reply\n");
        }
    }
    else if (strcmp(command, "writer") == 0)
    {
        if (arity(command, argc - 1, 3, 3))
        {
            script_writer(s, id, argv[2], argv[3]);
        }
    }
    else if (strcmp(command, "reader") == 0)
    {
        if (arity(command, argc - 1, 3, 3))
        {
            script_reader(s, id, argv[2], argv[3]);
        }
    }
    else if (strcmp(command, "replier") == 0)
    {
        if (arity(command, argc - 1, 6, 6))
        {
            script_replier(s, id, argv + 2);
        }
    }
    else if (strcmp(command, "write") == 0)
    {
        if (arity(command, argc - 1, 1, MAX_ARGS))
        {
            script_write(s, argc - 1, argv + 1);
        }
    }
    else if (strcmp(command, "quit") == 0)
    {
        if (arity(command, argc - 1, 0, 0))
        {
            s->quit = true;
        }
    }
    else
    {
        printf("err usage: unknown command %s\n", command);
    }
}

// run_script reads commands from stdin until quit or end of input, then
// deletes any open session. Between commands it runs the session whenever a
// datagram arrives, and otherwise after each heartbeat interval, so
// acknowledgements, retransmissions and heartbeats continue while idle.
static int run_script(
        uxrUDPTransport* transport,
        const struct options* opt)
{
    static char line[MAX_LINE];
    static struct script s;
    s.transport = transport;
    s.opt = opt;
    size_t len = 0;
    bool eof = false;
    int status = EXIT_SUCCESS;

    while (!s.quit)
    {
        char* end = memchr(line, '\n', len);
        if (end != NULL)
        {
            *end = '\0';
            script_command(&s, line);
            len -= (size_t) (end + 1 - line);
            memmove(line, end + 1, len);
            continue;
        }
        if (len == sizeof(line))
        {
            fail("script: command longer than %d bytes", MAX_LINE - 1);
            status = EXIT_USAGE;
            break;
        }
        if (eof)
        {
            if (len > 0)
            {
                fail("script: unterminated command at end of input");
                status = EXIT_USAGE;
            }
            break;
        }

        struct pollfd fds[2] = {
            {.fd = STDIN_FILENO, .events = POLLIN},
            {.fd = transport->platform.poll_fd.fd, .events = POLLIN},
        };
        int ready = poll(fds, s.open ? 2 : 1, s.open ? IDLE_MS : -1);
        if (ready < 0 && errno != EINTR)
        {
            fail("script: poll: %s", strerror(errno));
            status = EXIT_FAILURE;
            break;
        }
        if (ready > 0 && fds[0].revents != 0)
        {
            ssize_t n = read(STDIN_FILENO, line + len, sizeof(line) - len);
            if (n > 0)
            {
                len += (size_t) n;
            }
            else if (n == 0)
            {
                eof = true;
            }
            else if (errno != EINTR && errno != EAGAIN)
            {
                fail("script: read: %s", strerror(errno));
                status = EXIT_FAILURE;
                break;
            }
        }
        else if (s.open)
        {
            (void) uxr_run_session_timeout(&s.session, 0);
        }
    }

    bool closed = !s.open || close_session(&s.session, opt);
    if (s.quit)
    {
        printf(closed ? "ok quit\n" : "err quit: session not deleted\n");
    }
    if (!closed && status == EXIT_SUCCESS)
    {
        status = EXIT_FAILURE;
    }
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

    // Discovery opens its own socket.
    if (strcmp(opt.command, "discover") == 0)
    {
        return run_discover(&opt);
    }

    uxrUDPTransport transport;
    if (!uxr_init_udp_transport(&transport, UXR_IPv4, opt.host, opt.port))
    {
        fail("cannot open UDP transport to %s:%s", opt.host, opt.port);
        return EXIT_FAILURE;
    }

    if (strcmp(opt.command, "ping") == 0)
    {
        status = run_ping(&transport, &opt);
    }
    else if (strcmp(opt.command, "script") == 0)
    {
        status = run_script(&transport, &opt);
    }
    else
    {
        status = run_session(&transport, &opt);
    }

    uxr_close_udp_transport(&transport);
    return status;
}
