/*
  Copyright (c) DataStax, Inc.

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
*/

// Senzing fork: a SERVER_ERROR response must not defunct the connection it arrived on.
//
// YugabyteDB answers an ordinary distributed-transaction conflict ("Heartbeat: Transaction ... expired or aborted by a
// conflict") with a CQL SERVER_ERROR on a healthy connection. Upstream defuncted the connection for every SERVER_ERROR,
// which failed every other request in flight on it: a non-idempotent one surfaced as "Request timed out" long before
// its timeout. Under contention that cascaded across every connection to every host until "No hosts available"
// (measured: YugabyteDB RF=3 standby smokes, G2 YCQL store port, 2026-12-06).

#include "unit.hpp"

#include "query_request.hpp"
#include "session.hpp"

using namespace datastax::internal::core;

namespace {
const char* const kSlowQuery = "SELECT slow";
const char* const kServerErrorQuery = "SELECT server_error";
} // namespace

class YbServerErrorUnitTest : public Unit {
public:
  void TearDown() {
    ASSERT_TRUE(session.close()->wait_for(WAIT_FOR_TIME));
    Unit::TearDown();
  }

  void connect() {
    Config config;
    config.contact_points().push_back(Address("127.0.0.1", 9042));
    config.set_core_connections_per_host(1); // both requests share ONE connection
    Future::Ptr connect_future(session.connect(config));
    ASSERT_TRUE(connect_future->wait_for(WAIT_FOR_TIME))
        << "Timed out waiting for session to connect";
    ASSERT_FALSE(connect_future->error()) << cass_error_desc(connect_future->error()->code) << ": "
                                          << connect_future->error()->message;
  }

  Session session;
};

TEST_F(YbServerErrorUnitTest, ServerErrorDoesNotFailOtherRequestsOnTheConnection) {
  mockssandra::SimpleRequestHandlerBuilder builder;
  builder.on(mockssandra::OPCODE_QUERY)
      .system_local()
      .system_peers()
      .is_query(kSlowQuery)
      .then(mockssandra::Action::Builder().wait(500).empty_rows_result(1))
      .is_query(kServerErrorQuery)
      .then(mockssandra::Action::Builder().error(
          mockssandra::ERROR_SERVER_ERROR,
          "Heartbeat: Transaction expired or aborted by a conflict"))
      .empty_rows_result(1);
  mockssandra::SimpleCluster cluster(builder.build());
  ASSERT_EQ(cluster.start_all(), 0);

  connect();

  add_logging_critera("Defuncting the connection");

  // In flight first (non-idempotent, as a G2 write is), then the SERVER_ERROR on the same connection.
  ResponseFuture::Ptr slow(session.execute(Request::ConstPtr(new QueryRequest(kSlowQuery, 0))));
  ResponseFuture::Ptr failed(
      session.execute(Request::ConstPtr(new QueryRequest(kServerErrorQuery, 0))));

  ASSERT_TRUE(failed->wait_for(WAIT_FOR_TIME));
  ASSERT_TRUE(failed->error());
  EXPECT_EQ(CASS_ERROR_SERVER_SERVER_ERROR, failed->error()->code); // the caller still sees its own error

  ASSERT_TRUE(slow->wait_for(WAIT_FOR_TIME));
  EXPECT_FALSE(slow->error()) << cass_error_desc(slow->error()->code) << ": "
                              << slow->error()->message; // CONTROL: upstream fails it "Request timed out"

  EXPECT_EQ(0, logging_criteria_count());

  // The connection is still usable: a later request on it succeeds.
  ResponseFuture::Ptr after(session.execute(Request::ConstPtr(new QueryRequest("SELECT after", 0))));
  ASSERT_TRUE(after->wait_for(WAIT_FOR_TIME));
  EXPECT_FALSE(after->error());
}

// Senzing fork: a NEW_NODE or MOVED_NODE topology event for a host the driver ALREADY KNOWS must not remove and re-add it.
//
// YugabyteDB re-announces its existing tservers with these events (measured: every client of an RF=3 cluster received
// 24 "New node ... added" + 8 "Node ... moved" events for its three known hosts in the same millisecond, on a 5-minute
// grid). Upstream handled each as HOST_REMOVE then HOST_ADD; the remove closes the host's connection pool, failing every
// request in flight on it ("Request timed out" for a non-idempotent one) and, with all three hosts at once, "No hosts
// available" (G2 YCQL store port, RF=3 standby smokes r1-r6, 2026-12-06).
class YbTopologyEventUnitTest : public YbServerErrorUnitTest {
public:
  void expect_in_flight_requests_survive(const mockssandra::Event::Ptr& event) {
    mockssandra::SimpleRequestHandlerBuilder builder;
    builder.on(mockssandra::OPCODE_QUERY)
        .system_local()
        .system_peers()
        .is_query(kSlowQuery)
        .then(mockssandra::Action::Builder().wait(1000).empty_rows_result(1))
        .empty_rows_result(1);
    mockssandra::SimpleCluster cluster(builder.build(), 3); // the event names a PEER, as YugabyteDB's do
    ASSERT_EQ(cluster.start_all(), 0);

    connect();

    add_logging_critera("that we already have");

    // Six in flight: the round-robin plan puts two on each host, including the peer the event names.
    Vector<ResponseFuture::Ptr> slow;
    for (int i = 0; i < 6; ++i) {
      slow.push_back(session.execute(Request::ConstPtr(new QueryRequest(kSlowQuery, 0))));
    }
    test::Utils::msleep(100); // the requests are on the wire before the event
    cluster.event(event);

    for (size_t i = 0; i < slow.size(); ++i) {
      ASSERT_TRUE(slow[i]->wait_for(WAIT_FOR_TIME));
      EXPECT_FALSE(slow[i]->error()) << i << ": " << cass_error_desc(slow[i]->error()->code) << ": "
                                     << slow[i]->error()->message; // CONTROL: upstream fails those on the peer
    }

    EXPECT_EQ(0, logging_criteria_count());
  }
};

TEST_F(YbTopologyEventUnitTest, NewNodeEventForAKnownPeerKeepsItsConnections) {
  expect_in_flight_requests_survive(
      mockssandra::TopologyChangeEvent::new_node(Address("127.0.0.2", 9042)));
}

TEST_F(YbTopologyEventUnitTest, MovedNodeEventForAKnownPeerKeepsItsConnections) {
  expect_in_flight_requests_survive(
      mockssandra::TopologyChangeEvent::moved_node(Address("127.0.0.2", 9042)));
}
