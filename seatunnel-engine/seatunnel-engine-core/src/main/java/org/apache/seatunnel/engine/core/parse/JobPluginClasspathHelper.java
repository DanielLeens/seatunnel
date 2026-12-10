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

import org.apache.seatunnel.shade.com.typesafe.config.Config;

import org.apache.seatunnel.api.common.PluginIdentifier;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.constants.CollectionConstants;
import org.apache.seatunnel.common.constants.PluginType;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.loader.SeaTunnelChildFirstClassLoader;
import org.apache.seatunnel.plugin.discovery.PluginDiscovery;
import org.apache.seatunnel.plugin.discovery.seatunnel.SeaTunnelSinkPluginDiscovery;
import org.apache.seatunnel.plugin.discovery.seatunnel.SeaTunnelSourcePluginDiscovery;
import org.apache.seatunnel.plugin.discovery.seatunnel.SeaTunnelTransformPluginDiscovery;

import java.net.MalformedURLException;
import java.net.URL;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public final class JobPluginClasspathHelper {

    private JobPluginClasspathHelper() {}

    /**
     * Third-party JAR URLs declared in {@code env} ({@link EnvCommonOptions#JARS}), same as {@link
     * MultipleTableJobConfigParser#fillJobConfigAndCommonJars()} appends to common plugin jars.
     *
     * @param envOptions the env section of the job config as a {@link ReadonlyConfig}
     * @return list of resolved third-party JAR URLs (may be empty)
     */
    public static List<URL> thirdPartyJarsFromEnv(ReadonlyConfig envOptions) {
        String jarsOption = envOptions.getOptional(EnvCommonOptions.JARS).orElse("");
        return new ArrayList<>(
                Common.getThirdPartyJars(jarsOption).stream()
                        .map(Path::toUri)
                        .map(
                                uri -> {
                                    try {
                                        return uri.toURL();
                                    } catch (MalformedURLException e) {
                                        throw new SeaTunnelEngineException(
                                                "the uri of jar illegal:" + uri, e);
                                    }
                                })
                        .collect(Collectors.toList()));
    }

    /**
     * Connector JAR URLs for the given plugin configs, plus {@code commonPluginJars}, matching the
     * discovery rules used when building the pipeline:
     *
     * <ul>
     *   <li>SOURCE – {@link SeaTunnelSourcePluginDiscovery#getPluginJarAndDependencyPaths}
     *   <li>TRANSFORM – {@link SeaTunnelTransformPluginDiscovery#getPluginJarPaths}
     *   <li>SINK – {@link SeaTunnelSinkPluginDiscovery#getPluginJarAndDependencyPaths}
     * </ul>
     *
     * @param configs list of raw plugin {@link Config} blocks
     * @param type the plugin type (SOURCE, TRANSFORM, or SINK)
     * @param commonPluginJars third-party jars already resolved from env; appended to the result
     * @return mutable list of connector JAR URLs (connector jars first, then common jars)
     */
    public static List<URL> connectorJarList(
            List<? extends Config> configs, PluginType type, List<URL> commonPluginJars) {
        return new ConnectorJars().forConfigs(configs, type, commonPluginJars);
    }

    /** Keeps class-loader and action JAR resolution consistent during one parse. */
    static final class ConnectorJars {
        private final Map<PluginType, PluginDiscovery<?>> discoveries =
                new EnumMap<>(PluginType.class);
        private final Map<PluginIdentifier, List<URL>> resolved = new HashMap<>();

        List<URL> forConfigs(
                List<? extends Config> configs, PluginType type, List<URL> commonPluginJars) {
            List<String> factories =
                    configs.stream()
                            .map(ConfigParserUtil::getFactoryId)
                            .collect(Collectors.toList());
            if (type != PluginType.SOURCE
                    && type != PluginType.SINK
                    && type != PluginType.TRANSFORM) {
                throw new IllegalArgumentException("Unsupported plugin type: " + type);
            }
            Stream<URL> urls =
                    factories.stream()
                            .flatMap(factory -> forPlugin(type, factory).stream())
                            .distinct();
            if (type != PluginType.TRANSFORM) {
                urls = urls.sorted(Comparator.comparing(URL::toString));
            }
            List<URL> jarPaths = urls.collect(Collectors.toCollection(ArrayList::new));
            jarPaths.addAll(commonPluginJars);
            return jarPaths;
        }

        List<URL> forPlugin(PluginType type, String factory) {
            PluginIdentifier identifier =
                    PluginIdentifier.of(
                            CollectionConstants.SEATUNNEL_PLUGIN, type.getType(), factory);
            List<URL> jarPaths = resolved.get(identifier);
            if (jarPaths == null) {
                PluginDiscovery<?> discovery =
                        discoveries.computeIfAbsent(type, ConnectorJars::discovery);
                List<PluginIdentifier> identifiers = Collections.singletonList(identifier);
                jarPaths =
                        type == PluginType.TRANSFORM
                                ? discovery.getPluginJarPaths(identifiers)
                                : discovery.getPluginJarAndDependencyPaths(identifiers);
                if (!jarPaths.isEmpty()
                        && (type == PluginType.TRANSFORM
                                || !discovery.getPluginJarPaths(identifiers).isEmpty())) {
                    resolved.put(identifier, jarPaths);
                } else {
                    // A later lookup can retry discovery after a missing or unreadable JAR.
                    discoveries.remove(type);
                }
            }
            return jarPaths;
        }

        private static PluginDiscovery<?> discovery(PluginType type) {
            switch (type) {
                case SOURCE:
                    return new SeaTunnelSourcePluginDiscovery();
                case TRANSFORM:
                    return new SeaTunnelTransformPluginDiscovery();
                case SINK:
                    return new SeaTunnelSinkPluginDiscovery();
                default:
                    throw new IllegalArgumentException("Unsupported plugin type: " + type);
            }
        }
    }

    /**
     * Merged URL list for source + transform connectors (distinct), as in {@link
     * MultipleTableJobConfigParser#parse(org.apache.seatunnel.engine.core.classloader.ClassLoaderService)}.
     *
     * @param sourceConnectorJars JAR URLs resolved for source plugins
     * @param transformConnectorJars JAR URLs resolved for transform plugins
     * @return deduplicated union of both lists (source-first order)
     */
    public static List<URL> mergedSourceAndTransformJarUrls(
            List<URL> sourceConnectorJars, List<URL> transformConnectorJars) {
        return Stream.of(sourceConnectorJars, transformConnectorJars)
                .flatMap(Collection::stream)
                .distinct()
                .collect(Collectors.toList());
    }

    /**
     * Class loader for local execution when no {@link
     * org.apache.seatunnel.engine.core.classloader.ClassLoaderService} is involved: child-first
     * over {@code connectorJars} with {@code parentClassLoader} as parent.
     *
     * @param parentClassLoader the parent classloader (typically the current thread context CL)
     * @param connectorJars JAR URLs to expose in the child-first layer
     * @return a new {@link SeaTunnelChildFirstClassLoader}
     */
    public static ClassLoader createLocalPluginClassLoader(
            ClassLoader parentClassLoader, List<URL> connectorJars) {
        return new SeaTunnelChildFirstClassLoader(connectorJars, parentClassLoader);
    }
}
