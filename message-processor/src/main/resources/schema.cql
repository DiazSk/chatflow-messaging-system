-- One table per question the app asks. Statements are separated by a semicolon at the end of a line.
-- Every key comes from the event, so writing the same event twice changes nothing.

CREATE KEYSPACE IF NOT EXISTS chat
    WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': ${replicas}};

-- "Latest messages in a room, then older ones."
-- One partition per room and day. At roughly 200 bytes a message, a room passes Cassandra's advised
-- 100 MB per partition at about 500,000 messages a day; split the day into hours if one gets there.
CREATE TABLE IF NOT EXISTS chat.messages_by_room (
    room_id           int,
    day               date,
    created_at        timestamp,
    message_id        uuid,
    client_message_id text,
    user_id           int,
    username          text,
    message           text,
    message_type      text,
    sent_at           timestamp,
    PRIMARY KEY ((room_id, day), created_at, message_id)
) WITH CLUSTERING ORDER BY (created_at DESC, message_id DESC);

-- "Everything one user said, newest first." month is the first day of that month.
CREATE TABLE IF NOT EXISTS chat.messages_by_user (
    user_id           int,
    month             date,
    created_at        timestamp,
    message_id        uuid,
    client_message_id text,
    room_id           int,
    username          text,
    message           text,
    message_type      text,
    sent_at           timestamp,
    PRIMARY KEY ((user_id, month), created_at, message_id)
) WITH CLUSTERING ORDER BY (created_at DESC, message_id DESC);

-- "Which days does this room have messages on?" Saves reading an empty partition for every quiet day.
CREATE TABLE IF NOT EXISTS chat.room_days (
    room_id int,
    day     date,
    PRIMARY KEY (room_id, day)
) WITH CLUSTERING ORDER BY (day DESC);
