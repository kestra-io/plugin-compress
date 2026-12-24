package io.kestra.plugin.compress;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.ZipInputStream;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.storages.StorageInterface;
import io.kestra.core.tenant.TenantService;
import io.kestra.core.utils.TestsUtils;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class ArchiveCompressRenderTest {
    @Inject
    private CompressUtils compressUtils;

    @Inject
    private RunContextFactory runContextFactory;

    @Inject
    private StorageInterface storageInterface;

    @Test
    void entryNameReadFromFileIsKeptAsText() throws Exception {
        var content = compressUtils.uploadToStorageString("1");
        var records = storeRecords(Map.of("entry-{{ 7 * 7 }}.txt", content.toString()));

        assertThat(compress(records.toString(), Map.of()), contains("entry-{{ 7 * 7 }}.txt"));
    }

    @Test
    void uriReadFromFileIsKeptAsText() throws Exception {
        var records = storeRecords(Map.of("a.txt", "{{ inputs.uri }}"));
        var inputs = Map.<String, Object>of("uri", compressUtils.uploadToStorageString("1").toString());

        var exception = assertThrows(Exception.class, () -> compress(records.toString(), inputs));

        assertThat(exception.getMessage(), containsString("{{ inputs.uri }}"));
    }

    @Test
    void inlineMapIsRenderedOnce() throws Exception {
        assertThat(compress(inlineEntry("first"), inputs()), contains("first-{{ 7 * 7 }}.txt"));
    }

    @Test
    void inlineListOfMapsIsRenderedOnce() throws Exception {
        var from = List.of(inlineEntry("first"), inlineEntry("second"));

        assertThat(compress(from, inputs()), contains("first-{{ 7 * 7 }}.txt", "second-{{ 7 * 7 }}.txt"));
    }

    @Test
    void jsonStringIsRenderedOnce() throws Exception {
        var from = "{\"{{ 'first' }}-{{ inputs.name }}\": \"{{ inputs.uri }}\"}";

        assertThat(compress(from, inputs()), contains("first-{{ 7 * 7 }}.txt"));
    }

    private Map<String, Object> inputs() throws Exception {
        return Map.of(
            "name", "{{ 7 * 7 }}.txt",
            "uri", compressUtils.uploadToStorageString("1").toString()
        );
    }

    // a LinkedHashMap, as `Data` returns a list starting with a `Map.of` unrendered
    private static Map<String, Object> inlineEntry(String prefix) {
        var entry = new LinkedHashMap<String, Object>();
        entry.put(prefix + "-{{ inputs.name }}", "{{ inputs.uri }}");
        return entry;
    }

    private URI storeRecords(Map<String, Object> record) throws Exception {
        var output = new ByteArrayOutputStream();
        FileSerde.write(output, record);
        return compressUtils.uploadToStorageBytes(output.toByteArray());
    }

    private List<String> compress(Object from, Map<String, Object> inputs) throws Exception {
        var task = ArchiveCompress.builder()
            .id("unit-test")
            .type(ArchiveCompress.class.getName())
            .algorithm(Property.ofValue(ArchiveDecompress.ArchiveAlgorithm.ZIP))
            .from(from)
            .build();

        var uri = task.run(TestsUtils.mockRunContext(runContextFactory, task, inputs)).getUri();

        try (
            var stored = storageInterface.get(TenantService.MAIN_TENANT, null, uri);
            var zip = new ZipInputStream(new ByteArrayInputStream(stored.readAllBytes()), StandardCharsets.UTF_8)
        ) {
            var names = new ArrayList<String>();
            for (var entry = zip.getNextEntry(); entry != null; entry = zip.getNextEntry()) {
                names.add(entry.getName());
            }
            return names;
        }
    }
}
