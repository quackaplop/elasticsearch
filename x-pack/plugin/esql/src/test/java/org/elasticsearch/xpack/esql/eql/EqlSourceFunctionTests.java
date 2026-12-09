/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.eql;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.plan.logical.EqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedEqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedMetadata;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunction;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionInvocation;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionRegistry;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionResolver;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionSignature;
import org.junit.Before;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.analyzer;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.assertEqualsIgnoringIds;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;

/**
 * {@code FROM eql(...)} against the {@code EQL} source command it is written to mean.
 * <p>
 * Most of these hold the function to the command rather than to a fixed expectation: the same inputs are written both
 * ways, and the plan, the error or the analyzed schema of one is compared with the other's. A change to the command
 * that the function does not follow therefore fails here, which a test pinning each surface's output on its own
 * would not notice.
 */
public class EqlSourceFunctionTests extends ESTestCase {

    @Before
    public void requireSnapshot() {
        assumeTrue("the EQL source command is snapshot-only", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());
        assumeTrue("source functions are snapshot-only", EsqlCapabilities.Cap.FROM_SOURCE_FUNCTION.isEnabled());
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testBindsTheCommandsRelation() {
        UnresolvedEqlRelation eql = as(function("FROM eql(\"logs-*\", \"process where true\")"), UnresolvedEqlRelation.class);

        assertThat(eql.indexPattern().indexPattern(), equalTo("logs-*"));
        assertThat(eql.query(), equalTo("process where true"));
        assertThat(eql.mode(), equalTo(EqlRelation.Mode.EVENT));
        assertFalse(eql.hasExplicitLimit());
        assertThat(eql.options(), equalTo(Map.of()));
        assertThat(eql.metadataFields(), hasSize(0));
    }

    public void testTheQueryDecidesTheMode() {
        UnresolvedEqlRelation eql = as(
            function("FROM eql(\"logs-*\", \"sequence [process where true] [network where true] | tail 2\")"),
            UnresolvedEqlRelation.class
        );
        assertThat(eql.mode(), equalTo(EqlRelation.Mode.SEQUENCE));
        assertTrue(eql.hasExplicitLimit());
    }

    public void testOptionsReachTheRelation() {
        UnresolvedEqlRelation eql = as(
            function("FROM eql(\"logs-*\", \"process where true\", {\"size\": 5, \"result_position\": \"head\"})"),
            UnresolvedEqlRelation.class
        );
        assertThat(eql.options(), equalTo(Map.of("size", 5, "result_position", "head")));
    }

    public void testMetadataReachesTheRelation() {
        LogicalPlan plan = function("FROM eql(\"logs-*\", \"process where true\") METADATA _source, _id");
        UnresolvedEqlRelation eql = as(as(plan, UnresolvedMetadata.class).child(), UnresolvedEqlRelation.class);
        assertThat(eql.metadataFields().stream().map(NamedExpression::name).toList(), contains("_source", "_id"));
    }

    /**
     * The function means what the command means: for the same inputs the leaf it binds equals the leaf the command
     * parses to. A string argument is compared with the quoted pattern, which is the form a string has.
     */
    public void testFunctionAndCommandBindTheSameRelation() {
        String[][] cases = {
            { "\"logs-*\"", "\"process where true\"", null, null },
            { "\"logs-a,logs-b\"", "\"sequence [process where true] [network where true] | tail 2\"", null, null },
            { "\"cluster:logs\"", "\"sample by category [process where true] [network where true]\"", null, null },
            { "\"logs-*\"", "\"process where true\"", "{\"size\": 5, \"fetch_size\": 100, \"result_position\": \"head\"}", null },
            { "\"logs-*\"", "\"process where true\"", "{\"timestamp_field\": \"ts\", \"allow_partial_sequence_results\": true}", null },
            { "\"logs-*\"", "\"process where true\"", null, "_index, _id, _source" },
            { "\"logs-*\"", "\"process where true\"", "{\"size\": 3}", "_id" } };
        for (String[] c : cases) {
            String metadata = c[3] == null ? "" : " METADATA " + c[3];
            String command = "EQL " + c[0] + " " + c[1] + metadata + (c[2] == null ? "" : " WITH " + c[2]);
            String function = "FROM eql(" + c[0] + ", " + c[1] + (c[2] == null ? "" : ", " + c[2]) + ")" + metadata;

            LogicalPlan bound = function(function);
            // FROM keeps a METADATA clause on a wrapper over its sources, which the analyzer strips once the leaf
            // below has bound the names; the leaf is what has to match.
            if (c[3] != null) {
                bound = as(bound, UnresolvedMetadata.class).child();
            }
            assertEqualsIgnoringIds(command + " vs " + function, TEST_PARSER.parseQuery(command), bound);
        }
    }

    /** Every input the command refuses, the function refuses with the same words, apart from where it points. */
    public void testFunctionRefusesWhatTheCommandRefuses() {
        String[][] cases = {
            { "\"index|pattern\"", "\"process where true\"", null },
            { "\"logs,,other\"", "\"process where true\"", null },
            { "\"logs-*\"", "\"process where\"", null },
            { "\"logs-*\"", "\"sample by c [a where true] ![b where true]\"", null },
            { "\"logs-*\"", "\"process where true\"", "{\"bogus\": 1}" },
            { "\"logs-*\"", "\"process where true\"", "{\"size\": \"ten\"}" },
            { "\"logs-*\"", "\"process where true\"", "{\"size\": -1}" },
            { "\"logs-*\"", "\"process where true\"", "{\"size\": 3.5}" },
            { "\"logs-*\"", "\"process where true\"", "{\"fetch_size\": 1}" },
            { "\"logs-*\"", "\"process where true\"", "{\"result_position\": \"TAIL\"}" },
            { "\"logs-*\"", "\"process where true\"", "{\"allow_partial_sequence_results\": \"yes\"}" } };
        for (String[] c : cases) {
            String command = "EQL " + c[0] + " " + c[1] + (c[2] == null ? "" : " WITH " + c[2]);
            String function = "FROM eql(" + c[0] + ", " + c[1] + (c[2] == null ? "" : ", " + c[2]) + ")";

            ParsingException fromCommand = expectThrows(ParsingException.class, () -> TEST_PARSER.parseQuery(command));
            ParsingException fromFunction = expectThrows(ParsingException.class, () -> function(function));
            assertThat(function, fromFunction.getErrorMessage(), equalTo(fromCommand.getErrorMessage()));
        }
    }

    /** The indices are the first argument, so naming them as an option is refused and said so, as the command does. */
    public void testIndicesIsNotAnOption() {
        ParsingException e = expectThrows(
            ParsingException.class,
            () -> function("FROM eql(\"logs-*\", \"process where true\", {\"indices\": \"other\"})")
        );
        assertThat(e.getMessage(), containsString("[indices] is the first argument of [eql], not an option"));
        assertThat(e.getMessage(), not(containsString("WITH")));
    }

    /** An error about an option points at the options, not at the call. */
    public void testAnOptionErrorPointsAtTheOptions() {
        ParsingException e = expectThrows(
            ParsingException.class,
            () -> function("FROM eql(\"logs-*\", \"process where true\", {\"bogus\": 1})")
        );
        assertThat(e.getLineNumber(), equalTo(1));
        assertThat(e.getColumnNumber(), equalTo(42));
    }

    public void testTheShapeIsChecked() {
        ParsingException tooFew = expectThrows(ParsingException.class, () -> function("FROM eql(\"logs-*\")"));
        assertThat(tooFew.getMessage(), containsString("[eql] takes [pattern, query, [options]], found [1]"));

        ParsingException queryAsOptions = expectThrows(ParsingException.class, () -> function("FROM eql(\"logs-*\", {\"size\": 1})"));
        assertThat(queryAsOptions.getMessage(), containsString("[eql] expects a string for [query]"));
    }

    /**
     * The EQL command refuses a view as its target while views are expanded. A function binds after that, so the
     * facility's own view check has to cover the relation this function returns.
     */
    public void testAViewIsRefused() {
        SourceFunctionResolver.ViewLookup viewV = (patterns, projectRouting, listener) -> {
            Map<String, String> found = new HashMap<>();
            for (String pattern : patterns) {
                if (pattern.trim().equals("v")) {
                    found.put("v", "v");
                }
            }
            listener.onResponse(found);
        };
        ParsingException e = expectThrows(ParsingException.class, () -> function("FROM eql(\"logs, v\", \"process where true\")", viewV));
        assertThat(e.getMessage(), containsString("source function [eql] cannot read view [v]"));

        // And an index beside the view is not refused for the view existing.
        as(function("FROM eql(\"logs\", \"process where true\")", viewV), UnresolvedEqlRelation.class);
    }

    /**
     * A malformed EQL query is refused while calls are validated, before any call in the source list binds, as the
     * command refuses it while the query is parsed. Shown with a second function whose binding is counted.
     */
    public void testAMalformedQueryIsRefusedBeforeAnythingBinds() {
        AtomicInteger bindings = new AtomicInteger();
        SourceFunction counting = new SourceFunction() {
            @Override
            public String name() {
                return "counting";
            }

            @Override
            public SourceFunctionSignature signature() {
                return SourceFunctionSignature.of();
            }

            @Override
            public void toRelation(
                SourceFunctionInvocation call,
                List<NamedExpression> metadataFields,
                ProjectMetadata projectMetadata,
                ActionListener<LeafPlan> listener
            ) {
                bindings.incrementAndGet();
                listener.onFailure(new IllegalStateException("not expected to bind"));
            }
        };
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(new EqlSourceFunction(), counting)),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new ThreadContext(Settings.EMPTY),
            SourceFunctionResolver.ViewLookup.NONE
        );
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        resolver.resolveSourceFunctions(TEST_PARSER.parseQuery("FROM counting(), eql(\"logs\", \"process where\")"), null, null, future);
        ParsingException e = expectThrows(ParsingException.class, future::actionGet);
        assertThat(e.getMessage(), containsString("cannot parse EQL query [process where]"));
        assertThat(bindings.get(), equalTo(0));
    }

    /** The analyzer gives both surfaces the same columns, the METADATA ones included. */
    public void testFunctionAndCommandAnalyzeToTheSameSchema() {
        for (String metadata : List.of("", " METADATA _index, _id, _source", " METADATA _source")) {
            for (String query : List.of("process where true", "sequence [process where true] [network where true]")) {
                List<Attribute> fromCommand = eqlLeafOutput(analyze(TEST_PARSER.parseQuery("EQL eql_test \"" + query + "\"" + metadata)));
                List<Attribute> fromFunction = eqlLeafOutput(analyze(function("FROM eql(\"eql_test\", \"" + query + "\")" + metadata)));
                assertThat(names(fromFunction), equalTo(names(fromCommand)));
                assertThat(
                    fromFunction.stream().map(Attribute::dataType).toList(),
                    equalTo(fromCommand.stream().map(Attribute::dataType).toList())
                );
            }
        }
    }

    /** A METADATA name the EQL delegate cannot populate is refused by the same analyzer check either way. */
    public void testUnsupportedMetadataIsRefusedTheSameWay() {
        String expected = "metadata field [_score] is not supported by the EQL command";
        VerificationException fromCommand = expectThrows(
            VerificationException.class,
            () -> analyze(TEST_PARSER.parseQuery("EQL eql_test \"process where true\" METADATA _score"))
        );
        assertThat(fromCommand.getMessage(), containsString(expected));
        VerificationException fromFunction = expectThrows(
            VerificationException.class,
            () -> analyze(function("FROM eql(\"eql_test\", \"process where true\") METADATA _score"))
        );
        assertThat(fromFunction.getMessage(), containsString(expected));
    }

    private static LogicalPlan function(String query) {
        return function(query, SourceFunctionResolver.ViewLookup.NONE);
    }

    /** Parses {@code query} and binds its source functions, with this function as the only one registered. */
    private static LogicalPlan function(String query, SourceFunctionResolver.ViewLookup views) {
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(new EqlSourceFunction())),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new ThreadContext(Settings.EMPTY),
            views
        );
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        resolver.resolveSourceFunctions(TEST_PARSER.parseQuery(query), null, null, future);
        return future.actionGet();
    }

    private static LogicalPlan analyze(LogicalPlan plan) {
        return analyzer().addIndex("eql_test", "mapping-eql_test.json").buildAnalyzer().analyze(plan);
    }

    private static List<Attribute> eqlLeafOutput(LogicalPlan analyzed) {
        List<EqlRelation> leaves = new ArrayList<>();
        analyzed.forEachDown(EqlRelation.class, leaves::add);
        assertThat(leaves, hasSize(1));
        return leaves.get(0).output();
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }
}
