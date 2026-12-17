/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.flowframework.common;

import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.flowframework.util.ParseUtils;
import org.opensearch.ml.common.FunctionName;
import org.opensearch.ml.common.connector.MLPostProcessFunction;
import org.opensearch.ml.common.connector.MLPreProcessFunction;
import org.opensearch.ml.common.dataset.TextDocsInputDataSet;
import org.opensearch.ml.common.input.MLInput;
import org.opensearch.ml.common.output.model.ModelTensor;
import org.opensearch.ml.common.utils.StringUtils;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.spi.json.JacksonJsonProvider;
import com.jayway.jsonpath.spi.mapper.JacksonMappingProvider;

/**
 * Verifies that the Bedrock Titan default use cases use ml-commons built-in pre/post-process functions
 * (so they keep working when Painless is disabled) and that the built-in functions produce the same
 * output as the Painless scripts they replaced.
 * <p>
 * The legacy* methods below are line-by-line ports of the Painless scripts previously shipped in the
 * defaults files, wrapped the same way ml-commons wraps a Painless pre/post-process function
 * (ConnectorUtils / DefaultPreProcessFunction / ScriptUtils / AbstractConnector#parseResponse).
 */
public class BedrockTitanDefaultsTests extends OpenSearchTestCase {

    private static final String PRE_PROCESS_KEY = "create_connector.actions.pre_process_function";
    private static final String POST_PROCESS_KEY = "create_connector.actions.post_process_function";

    private static final List<List<String>> TEXT_INPUTS = List.of(
        List.of("hello world"),
        List.of("say \"hi\"\nnew line\ttab \\ backslash / slash"),
        List.of("unicode é 中文 emoji 😀 <html> & 'quote' ="),
        List.of("{\"looks\":\"like json\"}"),
        List.of("123"),
        List.of(""),
        List.of("first doc", "second doc is ignored by both")
    );

    private static final Configuration JSON_PATH_CONF = Configuration.builder()
        .jsonProvider(new JacksonJsonProvider())
        .mappingProvider(new JacksonMappingProvider())
        .build();

    private static final List<String> BEDROCK_RESPONSES = List.of(
        "{\"embedding\":[0.1,-0.25,3.0E-5,1,0,-2],\"inputTextTokenCount\":3}",
        "{\"embedding\":[0.123456789012345,1.0E-10,-0.9999999],\"inputTextTokenCount\":5,\"message\":null}",
        "{\"inputTextTokenCount\":1,\"embedding\":[42]}"
    );

    public void testTitanTextEmbeddingDefaultsUseBuiltInFunctions() throws Exception {
        Map<String, String> defaults = loadDefaults("bedrock_titan_embedding_model_deploy");
        assertEquals(MLPreProcessFunction.TEXT_DOCS_TO_BEDROCK_EMBEDDING_INPUT, defaults.get(PRE_PROCESS_KEY));
        assertEquals(MLPostProcessFunction.BEDROCK_EMBEDDING, defaults.get(POST_PROCESS_KEY));
        assertTrue(MLPreProcessFunction.contains(defaults.get(PRE_PROCESS_KEY)));
        assertTrue(MLPostProcessFunction.contains(defaults.get(POST_PROCESS_KEY)));
    }

    public void testTitanMultimodalDefaultsUseBuiltInPostProcessFunction() throws Exception {
        for (String useCase : List.of("bedrock_titan_multimodal_model_deploy", "multimodal_search_with_bedrock_titan")) {
            Map<String, String> defaults = loadDefaults(useCase);
            assertEquals(useCase, MLPostProcessFunction.BEDROCK_EMBEDDING, defaults.get(POST_PROCESS_KEY));
            assertTrue(useCase, MLPostProcessFunction.contains(defaults.get(POST_PROCESS_KEY)));
            // The pre-process function intentionally stays Painless, see testMultimodalBuiltInPreProcessIsNotEquivalent
            assertFalse(useCase, MLPreProcessFunction.contains(defaults.get(PRE_PROCESS_KEY)));
        }
    }

    public void testTextEmbeddingPreProcessMatchesLegacyPainless() {
        for (List<String> docs : TEXT_INPUTS) {
            Map<String, String> builtIn = MLPreProcessFunction.get(MLPreProcessFunction.TEXT_DOCS_TO_BEDROCK_EMBEDDING_INPUT)
                .apply(textDocsInput(docs))
                .getParameters();
            assertEquals(docs.toString(), legacyTitanTextPreProcess(docs), builtIn);
            assertEquals(Map.of("inputText", docs.get(0)), builtIn);
        }
    }

    public void testEmbeddingPostProcessMatchesLegacyPainless() throws IOException {
        for (String response : BEDROCK_RESPONSES) {
            // Built-in path: ConnectorUtils#processOutput reads the default response filter, then applies the function.
            // ml-commons uses the json-smart provider, which is not on this classpath; Jackson yields the same List of numbers.
            Object filtered = JsonPath.using(JSON_PATH_CONF)
                .parse(response)
                .read(MLPostProcessFunction.getResponseFilter(MLPostProcessFunction.BEDROCK_EMBEDDING));
            List<ModelTensor> builtIn = MLPostProcessFunction.get(MLPostProcessFunction.BEDROCK_EMBEDDING).apply(filtered, null);
            assertEquals(1, builtIn.size());

            // Both legacy scripts (text and multimodal) build the same tensor for a non-empty embedding
            ModelTensor legacy = legacyTitanPostProcess(response);
            ModelTensor actual = builtIn.get(0);
            assertEquals(legacy.getName(), actual.getName());
            assertEquals(legacy.getDataType(), actual.getDataType());
            assertArrayEquals(legacy.getShape(), actual.getShape());
            assertEquals(legacy.getData().length, actual.getData().length);
            for (int i = 0; i < legacy.getData().length; i++) {
                assertEquals(legacy.getData()[i].doubleValue(), actual.getData()[i].doubleValue(), 0d);
            }
            // What is returned to callers (e.g. neural-search) is the serialized tensor: must be byte-identical
            assertArrayEquals(response, serialize(legacy), serialize(actual));
        }
    }

    public void testMultimodalBuiltInPreProcessIsNotEquivalent() {
        // Same output when both text and image are present ...
        List<String> both = List.of("a cat", "aW1hZ2U=");
        assertEquals(legacyTitanMultimodalPreProcess(both), multimodalBuiltIn(both));

        // ... but neural-search sends [null, image] for image-only input. The Painless script omits inputText,
        // so the "${parameters.inputText:-null}" placeholder becomes JSON null. The built-in function emits the
        // string "null", which would be sent to Bedrock as the text "null" and change the embedding.
        List<String> imageOnly = Arrays.asList(null, "aW1hZ2U=");
        assertEquals(Map.of("inputImage", "aW1hZ2U="), legacyTitanMultimodalPreProcess(imageOnly));
        assertEquals("null", multimodalBuiltIn(imageOnly).get("inputText"));
        assertNotEquals(legacyTitanMultimodalPreProcess(imageOnly), multimodalBuiltIn(imageOnly));
    }

    private static Map<String, String> loadDefaults(String useCase) throws Exception {
        return ParseUtils.parseJsonFileToStringToStringMap("/" + DefaultUseCases.getDefaultsFileByUseCaseName(useCase));
    }

    private static MLInput textDocsInput(List<String> docs) {
        return MLInput.builder().algorithm(FunctionName.REMOTE).inputDataset(TextDocsInputDataSet.builder().docs(docs).build()).build();
    }

    private static Map<String, String> multimodalBuiltIn(List<String> docs) {
        return MLPreProcessFunction.get(MLPreProcessFunction.TEXT_IMAGE_TO_BEDROCK_EMBEDDING_INPUT)
            .apply(textDocsInput(docs))
            .getParameters();
    }

    /** ml-commons escapes text docs, runs the script, then parses the script output (DefaultPreProcessFunction). */
    @SuppressWarnings("unchecked")
    private static Map<String, String> parseLegacyPreProcessOutput(String scriptOutput) {
        Map<String, Object> map = StringUtils.gson.fromJson(scriptOutput, Map.class);
        return StringUtils.convertScriptStringToJsonString(map);
    }

    /** Port of the removed Painless pre_process_function of bedrock-titan-embedding-defaults.json. */
    private static Map<String, String> legacyTitanTextPreProcess(List<String> docs) {
        List<String> textDocs = StringUtils.processTextDocs(docs);
        StringBuilder builder = new StringBuilder();
        builder.append("\"");
        String first = textDocs.get(0);
        builder.append(first);
        builder.append("\"");
        String parameters = "{" + "\"inputText\":" + builder + "}";
        return parseLegacyPreProcessOutput("{" + "\"parameters\":" + parameters + "}");
    }

    /** Port of the (kept) Painless pre_process_function of the Titan multimodal defaults. */
    private static Map<String, String> legacyTitanMultimodalPreProcess(List<String> docs) {
        List<String> textDocs = StringUtils.processTextDocs(docs);
        StringBuilder parametersBuilder = new StringBuilder("{");
        if (textDocs.size() > 0 && textDocs.get(0) != null) {
            parametersBuilder.append("\"inputText\":\"").append(textDocs.get(0)).append("\"");
            if (textDocs.size() > 1 && textDocs.get(1) != null) {
                parametersBuilder.append(",");
            }
        }
        if (textDocs.size() > 1 && textDocs.get(1) != null) {
            parametersBuilder.append("\"inputImage\":\"").append(textDocs.get(1)).append("\"");
        }
        parametersBuilder.append("}");
        return parseLegacyPreProcessOutput("{" + "\"parameters\":" + parametersBuilder + "}");
    }

    /**
     * Port of the removed Painless post_process_function (identical in the text and multimodal defaults for a
     * non-empty embedding). ml-commons parses the response into params (ScriptUtils), and parses the returned
     * JSON as a ModelTensor (AbstractConnector#parseResponse).
     */
    @SuppressWarnings("unchecked")
    private static ModelTensor legacyTitanPostProcess(String response) throws IOException {
        Map<String, Object> params = StringUtils.fromJson(response, "result");
        List<Object> embedding = (List<Object>) params.get("embedding");
        assertNotNull(embedding);
        assertFalse(embedding.isEmpty());
        List<Integer> shape = new ArrayList<>(List.of(embedding.size()));
        String json = "{"
            + "\"name\":\""
            + "sentence_embedding"
            + "\","
            + "\"data_type\":\""
            + "FLOAT32"
            + "\","
            + "\"shape\":"
            + shape
            + ","
            + "\"data\":"
            + embedding
            + "}";
        try (XContentParser parser = XContentType.JSON.xContent().createParser(NamedXContentRegistry.EMPTY, null, json)) {
            parser.nextToken();
            return ModelTensor.parser(parser);
        }
    }

    private static byte[] serialize(ModelTensor tensor) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            tensor.writeTo(out);
            return BytesReference.toBytes(out.bytes());
        }
    }
}
