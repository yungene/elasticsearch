/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.get;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.get.TransportGetFromTranslogAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.XContentType;

import static org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;

/**
 * The response of the get-from-translog action, which carries the whole document source, is charged to the request breaker of the node
 * holding the indexing shard until it is written. A response the breaker has no room for is replaced by a 429.
 */
public class GetFromTranslogCircuitBreakerIT extends ESIntegTestCase {

    private static final String INDEX = "test";
    private static final int LARGE_SOURCE_CHARS = 3 * 1024 * 1024;
    private static final String REQUEST_LIMIT = "2mb";

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            // the test cluster randomly makes the request breaker a no-op
            .put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_TYPE_SETTING.getKey(), "memory")
            .build();
    }

    public void testResponseWithoutRoomInBreakerFails() throws Exception {
        // Only a response sent over the network is charged, so the request comes from another node than the one holding the shard
        internalCluster().ensureAtLeastNumDataNodes(2);
        createIndexReadFromTranslog();
        // Pin to json since parsing a large YAML file takes seconds
        prepareIndex(INDEX).setId("large").setSource(XContentType.JSON, "payload", randomAlphaOfLength(LARGE_SOURCE_CHARS)).get();
        ShardRouting shard = clusterService().state().routingTable().index(INDEX).shard(0).primaryShard();

        var response = safeGet(sendGetFromTranslog(shard, "large"));
        assertNotNull("the document should have been read from the translog", response.getResult());
        assertTrue(response.getResult().isExists());
        assertRequestBreakersReleased();

        updateClusterSettings(Settings.builder().put(REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), REQUEST_LIMIT));
        try {
            Exception e = expectThrows(Exception.class, sendGetFromTranslog(shard, "large")::actionGet);
            assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.TOO_MANY_REQUESTS));
            Throwable trip = ExceptionsHelper.unwrap(e, CircuitBreakingException.class);
            assertThat(trip, notNullValue());
            assertThat(trip.getMessage(), containsString("[RecyclerBytesStreamOutput]"));
            assertRequestBreakersReleased();

            // a document that is not in the translog makes a small response, which still fits
            response = safeGet(sendGetFromTranslog(shard, "missing"));
            assertNull(response.getResult());
        } finally {
            updateClusterSettings(Settings.builder().putNull(REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey()));
        }
        assertRequestBreakersReleased();
    }

    /**
     * Creates an index whose documents are read from the translog. Nothing may flush or refresh the shard before the documents are read,
     * see {@link MultiGetCircuitBreakerIT}.
     */
    private void createIndexReadFromTranslog() {
        assertAcked(
            prepareCreate(INDEX).setSettings(
                indexSettings(1, 0).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1)
                    .put(IndexSettings.INDEX_TRANSLOG_FLUSH_THRESHOLD_SIZE_SETTING.getKey(), "1pb")
                    .put(IndexSettings.INDEX_TRANSLOG_FLUSH_THRESHOLD_AGE_SETTING.getKey(), "1h")
            ).setMapping("payload", "type=keyword,index=false,doc_values=false")
        );
        ensureGreen(INDEX);
        // A realtime get makes the engine store translog locations, so that the documents indexed next can be read from the translog
        prepareIndex(INDEX).setId("0").setSource("payload", "first").get();
        client().prepareGet(INDEX, "0").get();
    }

    private static void assertRequestBreakersReleased() throws Exception {
        for (CircuitBreakerService service : internalCluster().getInstances(CircuitBreakerService.class)) {
            CircuitBreaker breaker = service.getBreaker(CircuitBreaker.REQUEST);
            assertBusy(() -> assertThat(breaker.getUsed(), equalTo(0L)));
        }
    }

    private PlainActionFuture<TransportGetFromTranslogAction.Response> sendGetFromTranslog(ShardRouting shard, String id) {
        var request = new TransportGetFromTranslogAction.Request(client().prepareGet(INDEX, id).request(), shard.shardId());
        DiscoveryNode shardNode = clusterService().state().nodes().get(shard.currentNodeId());
        String sender = randomValueOtherThan(shardNode.getName(), () -> randomFrom(internalCluster().getNodeNames()));
        var transportService = internalCluster().getInstance(TransportService.class, sender);
        assertThat(transportService.getLocalNode(), not(equalTo(shardNode)));
        PlainActionFuture<TransportGetFromTranslogAction.Response> response = new PlainActionFuture<>();
        transportService.sendRequest(
            shardNode,
            TransportGetFromTranslogAction.NAME,
            request,
            new ActionListenerResponseHandler<>(
                response,
                TransportGetFromTranslogAction.Response::new,
                transportService.getThreadPool().executor(ThreadPool.Names.GET)
            )
        );
        return response;
    }
}
