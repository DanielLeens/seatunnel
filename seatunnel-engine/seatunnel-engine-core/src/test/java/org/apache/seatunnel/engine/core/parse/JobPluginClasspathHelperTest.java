/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.engine.core.parse;

import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.common.PluginIdentifier;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.common.constants.PluginType;
import org.apache.seatunnel.plugin.discovery.seatunnel.SeaTunnelSourcePluginDiscovery;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedConstruction;

import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class JobPluginClasspathHelperTest {

    @Test
    void thirdPartyJarsFromEnv_emptyReadonlyConfig() {
        ReadonlyConfig env = ReadonlyConfig.fromMap(Collections.emptyMap());
        Assertions.assertTrue(JobPluginClasspathHelper.thirdPartyJarsFromEnv(env).isEmpty());
    }

    @Test
    void mergedSourceAndTransformJarUrls_distinctPreservesFirstEncounter(@TempDir Path dir)
            throws Exception {
        Path p1 = dir.resolve("a.jar");
        Path p2 = dir.resolve("b.jar");
        Path p3 = dir.resolve("c.jar");
        Files.createFile(p1);
        Files.createFile(p2);
        Files.createFile(p3);
        URL a = p1.toUri().toURL();
        URL b = p2.toUri().toURL();
        URL c = p3.toUri().toURL();

        List<URL> merged =
                JobPluginClasspathHelper.mergedSourceAndTransformJarUrls(
                        Arrays.asList(a, b), Arrays.asList(c, a));

        Assertions.assertEquals(3, merged.size());
        Assertions.assertEquals(a, merged.get(0));
        Assertions.assertEquals(b, merged.get(1));
        Assertions.assertEquals(c, merged.get(2));
    }

    @Test
    void connectorJarList_emptyConfigs_returnsOnlyCommonJars(@TempDir Path dir) throws Exception {
        Path jar = dir.resolve("common.jar");
        Files.createFile(jar);
        URL commonUrl = jar.toUri().toURL();
        List<URL> common = Collections.singletonList(commonUrl);

        for (PluginType type :
                new PluginType[] {PluginType.SOURCE, PluginType.TRANSFORM, PluginType.SINK}) {
            List<URL> urls =
                    JobPluginClasspathHelper.connectorJarList(
                            Collections.emptyList(), type, common);
            Assertions.assertEquals(
                    Collections.singletonList(commonUrl),
                    urls,
                    "empty plugin configs should still attach env common jars; type=" + type);
        }
    }

    @Test
    void sharesResolvedPathsBetweenClassLoaderAndActions(@TempDir Path dir) throws Exception {
        URL jar = dir.resolve("connector-jdbc.jar").toUri().toURL();
        List<PluginIdentifier> ids =
                Collections.singletonList(PluginIdentifier.of("seatunnel", "source", "Jdbc"));
        try (MockedConstruction<SeaTunnelSourcePluginDiscovery> discovery =
                mockConstruction(
                        SeaTunnelSourcePluginDiscovery.class,
                        (mock, context) -> {
                            when(mock.getPluginJarPaths(ids))
                                    .thenReturn(Collections.singletonList(jar));
                            when(mock.getPluginJarAndDependencyPaths(ids))
                                    .thenReturn(Collections.singletonList(jar));
                        })) {
            JobPluginClasspathHelper.ConnectorJars jars =
                    new JobPluginClasspathHelper.ConnectorJars();
            List<URL> classpath =
                    jars.forConfigs(
                            Collections.singletonList(
                                    ConfigFactory.parseString("plugin_name=Jdbc")),
                            PluginType.SOURCE,
                            Collections.emptyList());
            Assertions.assertEquals(Collections.singletonList(jar), classpath);
            Assertions.assertEquals(classpath, jars.forPlugin(PluginType.SOURCE, "Jdbc"));
            Assertions.assertEquals(1, discovery.constructed().size());
            verify(discovery.constructed().get(0)).getPluginJarAndDependencyPaths(ids);
        }
    }

    @Test
    void retriesWhenOnlyDependencyJarsArePresent(@TempDir Path dir) throws Exception {
        URL dependency = dir.resolve("dependency.jar").toUri().toURL();
        URL connector = dir.resolve("connector-jdbc.jar").toUri().toURL();
        List<PluginIdentifier> ids =
                Collections.singletonList(PluginIdentifier.of("seatunnel", "source", "Jdbc"));
        try (MockedConstruction<SeaTunnelSourcePluginDiscovery> discovery =
                mockConstruction(
                        SeaTunnelSourcePluginDiscovery.class,
                        (mock, context) -> {
                            if (context.getCount() == 1) {
                                when(mock.getPluginJarPaths(ids))
                                        .thenReturn(Collections.emptyList());
                                when(mock.getPluginJarAndDependencyPaths(ids))
                                        .thenReturn(Collections.singletonList(dependency));
                            } else {
                                when(mock.getPluginJarPaths(ids))
                                        .thenReturn(Collections.singletonList(connector));
                                when(mock.getPluginJarAndDependencyPaths(ids))
                                        .thenReturn(Arrays.asList(dependency, connector));
                            }
                        })) {
            JobPluginClasspathHelper.ConnectorJars jars =
                    new JobPluginClasspathHelper.ConnectorJars();
            Assertions.assertEquals(
                    Collections.singletonList(dependency),
                    jars.forPlugin(PluginType.SOURCE, "Jdbc"));
            Assertions.assertEquals(
                    Arrays.asList(dependency, connector),
                    jars.forPlugin(PluginType.SOURCE, "Jdbc"));
            Assertions.assertEquals(2, discovery.constructed().size());
        }
    }

    @Test
    void createLocalPluginClassLoader_setsParentClassLoader() {
        ClassLoader parent = Thread.currentThread().getContextClassLoader();
        ClassLoader pluginLoader =
                JobPluginClasspathHelper.createLocalPluginClassLoader(
                        parent, Collections.emptyList());
        Assertions.assertSame(parent, pluginLoader.getParent());
    }
}
