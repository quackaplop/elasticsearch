/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.eql;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.parser.ParserUtils;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedEqlRelation;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunction;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionInvocation;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionSignature;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionSignature.namedValues;
import static org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionSignature.optional;
import static org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionSignature.string;

/**
 * {@code FROM eql("<index pattern>", "<EQL query>", {options})}: the {@code EQL} source command written as a source
 * function.
 * <p>
 * It binds to the {@link UnresolvedEqlRelation} the command's parser builds for the same inputs, so everything past
 * binding — field resolution, authorization, the delegated search, the EQL usage counter — is the command's own
 * path rather than a second one. What runs before binding sees the call instead: plan telemetry labels it a source
 * function, and a view is refused by the facility, through the lookup view resolution uses for the command. The
 * pattern is checked as a quoted pattern after {@code FROM} is, the query and options through the same
 * {@link EqlRequests} calls the command makes, so the two surfaces refuse the same inputs.
 */
public final class EqlSourceFunction implements SourceFunction {

    private static final int PATTERN = 0;
    private static final int QUERY = 1;
    private static final int OPTIONS = 2;

    private static final SourceFunctionSignature SIGNATURE = SourceFunctionSignature.of(
        string("pattern"),
        string("query"),
        optional(namedValues("options"))
    );

    @Override
    public String name() {
        return "eql";
    }

    @Override
    public SourceFunctionSignature signature() {
        return SIGNATURE;
    }

    @Override
    public void validate(SourceFunctionInvocation call) {
        ParserUtils.validateIndexPattern(call.string(PATTERN), argumentSource(call, PATTERN));
        EqlRequests.inspectQuery(argumentSource(call, QUERY), call.string(QUERY));
        Map<String, Object> options = options(call);
        if (options.isEmpty() == false) {
            Source optionsSource = argumentSource(call, OPTIONS);
            // Worded apart from the command's refusal of the same key, because the indices are written somewhere
            // else here: the first argument rather than a leading pattern.
            if (options.containsKey("indices")) {
                throw new ParsingException(optionsSource, "[indices] is the first argument of [{}], not an option", name());
            }
            EqlRequests.validateOptions(optionsSource, options);
        }
    }

    @Override
    public void toRelation(
        SourceFunctionInvocation call,
        List<NamedExpression> metadataFields,
        ProjectMetadata projectMetadata,
        ActionListener<LeafPlan> listener
    ) {
        String query = call.string(QUERY);
        // Inspected again rather than carried over from validate, which has no way to hand anything on. It reads only
        // the query string, and the relation needs what it finds there.
        EqlRequests.QueryShape shape = EqlRequests.inspectQuery(argumentSource(call, QUERY), query);
        // The call's source stands where the command's does: both name the whole source the user wrote.
        listener.onResponse(
            new UnresolvedEqlRelation(
                call.source(),
                new IndexPattern(call.source(), call.string(PATTERN)),
                query,
                options(call),
                shape.mode(),
                shape.hasExplicitLimit(),
                metadataFields
            )
        );
    }

    private static Map<String, Object> options(SourceFunctionInvocation call) {
        Map<String, Object> options = call.namedValues(OPTIONS);
        return options == null ? Map.of() : options;
    }

    private static Source argumentSource(SourceFunctionInvocation call, int i) {
        return call.arguments().get(i).source();
    }
}
