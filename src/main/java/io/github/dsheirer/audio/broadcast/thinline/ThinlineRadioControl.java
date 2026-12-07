/*
 * *****************************************************************************
 * Copyright (C) 2014-2026 Dennis Sheirer
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>
 * ****************************************************************************
 */
package io.github.dsheirer.audio.broadcast.thinline;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.dsheirer.audio.broadcast.BroadcastConfiguration;
import io.github.dsheirer.audio.broadcast.BroadcastState;
import io.github.dsheirer.audio.broadcast.ConfiguredBroadcast;
import io.github.dsheirer.audio.broadcast.StreamingAdministrationService;
import io.github.dsheirer.audio.broadcast.StreamingConfigurationCodec;
import io.github.dsheirer.audio.broadcast.rdioscanner.RdioScannerConfiguration;
import io.github.dsheirer.channel.ChannelAdministrationService;
import io.github.dsheirer.controller.channel.Channel;
import io.github.dsheirer.preference.Preference;
import io.github.dsheirer.preference.UserPreferences;
import io.github.dsheirer.preference.thinline.ThinlineRadioPreference;
import io.github.dsheirer.source.tuner.Tuner;
import io.github.dsheirer.source.tuner.channel.TunerChannel;
import io.github.dsheirer.source.tuner.manager.DiscoveredTuner;
import io.github.dsheirer.source.tuner.manager.TunerSettingCatalog;
import io.github.dsheirer.source.tuner.manager.TunerSettingsService;
import io.github.dsheirer.source.tuner.manager.TunerStatus;
import io.github.dsheirer.stats.TunerDiagnosticService;
import io.github.dsheirer.util.ThreadPool;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Live control surface for the Thinline Radio admin page: state, tuners, spectrum, channels, streams and preferences.
 *
 * <p>Message and command formats follow Thinline's SDRTrunk.  Every change goes through the same VCE service as the
 * VCE web pages, so it is validated, saved and applied the same way.</p>
 */
class ThinlineRadioControl
{
    private static final Logger mLog = LoggerFactory.getLogger(ThinlineRadioControl.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int SPECTRUM_BINS = 1024;
    private static final long SPECTRUM_INTERVAL_MS = 100;
    private static final Set<String> PREFERENCE_HIDDEN = Set.of("password", "apikey", "secret", "token", "credential");

    private final ThinlineRadioServices mServices;
    private final Consumer<ObjectNode> mSender;
    private final Supplier<ObjectNode> mPermissions;
    private final ThinlineRadioPlaylist mPlaylist;
    private final ChannelIds mChannelIds = new ChannelIds();

    private volatile boolean mWatching;
    private ScheduledFuture<?> mWatchFuture;
    private volatile TunerDiagnosticService.Session mSpectrumSession;
    private volatile Thread mSpectrumThread;

    record Result(boolean ok, String error)
    {
        static Result success()
        {
            return new Result(true, "");
        }

        static Result failed(String error)
        {
            return new Result(false, error);
        }

        static Result failed(Exception e, String fallback)
        {
            return new Result(false, e.getMessage() == null || e.getMessage().isBlank() ? fallback : e.getMessage());
        }
    }

    /**
     * Stable numeric channel IDs for the admin page, which names channels by number.  VCE names channels by
     * configuration ID, so each configuration ID gets a number for as long as VCE runs.
     */
    static final class ChannelIds
    {
        private final Map<String,Integer> mByConfiguration = new LinkedHashMap<>();
        private final Map<Integer,String> mByNumber = new LinkedHashMap<>();
        private int mNext = 1;

        synchronized int number(String configurationId)
        {
            return mByConfiguration.computeIfAbsent(configurationId, id -> {
                int number = mNext++;
                mByNumber.put(number, id);
                return number;
            });
        }

        synchronized String configurationId(int number)
        {
            return mByNumber.get(number);
        }
    }

    ThinlineRadioControl(ThinlineRadioServices services, Consumer<ObjectNode> sender, Supplier<ObjectNode> permissions)
    {
        mServices = services;
        mSender = sender;
        mPermissions = permissions;
        mPlaylist = new ThinlineRadioPlaylist(services, sender, mChannelIds);
    }

    synchronized void setWatching(boolean watching)
    {
        mWatching = watching;

        if(!watching)
        {
            closeSpectrum();

            if(mWatchFuture != null)
            {
                mWatchFuture.cancel(false);
                mWatchFuture = null;
            }

            return;
        }

        if(mWatchFuture == null || mWatchFuture.isCancelled())
        {
            mWatchFuture = ThreadPool.SCHEDULED.scheduleAtFixedRate(this::publishState, 0, 1, TimeUnit.SECONDS);
        }

        mPlaylist.publish();
    }

    void stop()
    {
        setWatching(false);
    }

    Result handle(JsonNode command)
    {
        String name = command.path("command").asText("");

        try
        {
            return switch(name)
            {
                case "watch" ->
                {
                    setWatching(command.path("enabled").asBoolean());
                    yield Result.success();
                }
                case "setTuner" -> setTunerEnabled(command.path("tunerId").asText(""), command.path("enabled").asBoolean());
                case "setPpm" -> setTunerSetting(command.path("tunerId").asText(""), "frequency_correction_ppm",
                    command.path("ppm").asDouble());
                case "setFrequency" -> setTunerSetting(command.path("tunerId").asText(""), "frequency_mhz",
                    command.path("frequencyHz").asLong() / 1_000_000.0);
                case "setChannel" -> setChannel(command);
                case "spectrum" -> spectrum(command.path("tunerId").asText(""), command.path("enabled").asBoolean());
                case "playlist" -> mPlaylist.publish();
                case "aliases" -> mPlaylist.aliases(command);
                case "saveChannel" -> mPlaylist.saveChannel(command, false);
                case "addChannel" -> mPlaylist.saveChannel(command, true);
                case "deleteChannel" -> mPlaylist.deleteChannel(command);
                case "cloneChannel" -> mPlaylist.cloneChannel(command);
                case "saveAlias" -> mPlaylist.saveAlias(command);
                case "deleteAlias" -> mPlaylist.deleteAlias(command);
                case "saveChannelMap", "deleteChannelMap" -> Result.failed("VCE does not use channel maps");
                case "channelSettings" -> mPlaylist.channelSettings(command);
                case "saveChannelSettings" -> mPlaylist.saveChannelSettings(command);
                case "setAliasStream" -> mPlaylist.setAliasStream(command);
                case "setAliasStreamAll" -> mPlaylist.setAliasStreamAll(command);
                case "tunerSettings" -> tunerSettings(command.path("tunerId").asText(""));
                case "saveTunerSettings" -> saveTunerSettings(command.path("tunerId").asText(""), command.path("values"));
                case "setStream" -> setStreamEnabled(command.path("name").asText(""), command.path("enabled").asBoolean());
                case "streamSettings" -> streamSettings(command.path("name").asText(""));
                case "saveStreamSettings" -> saveStreamSettings(command.path("name").asText(""), command.path("values"));
                case "addStream" -> addStream(command.path("streamType").asText(""), command.path("name").asText(""));
                case "deleteStream" -> deleteStream(command.path("name").asText(""));
                case "preferences" -> preferences();
                case "savePreferences" -> savePreferences(command.path("section").asText(""), command.path("values"));
                default -> Result.failed("Unknown command");
            };
        }
        catch(Exception e)
        {
            mLog.warn("Thinline Radio remote command [{}] failed", name, e);
            return Result.failed(e, "Command failed");
        }
    }

    private void publishState()
    {
        if(!mWatching)
        {
            return;
        }

        try
        {
            ObjectNode body = MAPPER.createObjectNode();
            body.put("type", "state");
            body.set("tuners", tunerState());
            body.set("channels", channelState());
            body.set("streams", streamState());
            body.set("streamTypes", streamTypes());
            body.set("permissions", mPermissions.get());
            mSender.accept(body);
        }
        catch(Exception e)
        {
            mLog.debug("Unable to publish receiver state to Thinline Radio", e);
        }
    }

    private ArrayNode tunerState()
    {
        ArrayNode tuners = MAPPER.createArrayNode();

        for(DiscoveredTuner discovered: snapshotTuners())
        {
            TunerStatus status = discovered.getTunerStatus();
            ObjectNode node = tuners.addObject();
            node.put("id", text(discovered.getId()));
            node.put("enabled", discovered.isEnabled());
            node.put("status", status == null ? "" : status.name());
            node.put("statusLabel", status == null ? "" : status.toString());
            node.put("error", text(discovered.getErrorMessage()));
            Tuner tuner = discovered.hasTuner() ? discovered.getTuner() : null;

            if(tuner != null)
            {
                node.put("name", text(tuner.getPreferredName()));
                node.put("frequencyHz", tuner.getTunerController().getFrequency());
                node.put("sampleRate", tuner.getTunerController().getSampleRate());
                node.put("bandwidthHz", tuner.getTunerController().getBandwidth());
                node.put("ppm", tuner.getTunerController().getFrequencyCorrection());
                long frequency = tuner.getTunerController().getFrequency();
                node.put("measuredPpm", frequency <= 0 ? 0 :
                    Math.round(tuner.getTunerController().getMeasuredFrequencyError() * 1e7 / frequency) / 10.0);
                node.put("channelCount", tuner.getChannelSourceManager().getTunerChannelCount());
                node.put("type", tuner.getTunerType() == null ? "" : tuner.getTunerType().toString());
            }
            else
            {
                node.put("name", text(discovered.getId()));
                node.put("frequencyHz", 0);
                node.put("sampleRate", 0);
                node.put("bandwidthHz", 0);
                node.put("ppm", 0);
                node.put("measuredPpm", 0);
                node.put("channelCount", 0);
            }
        }

        return tuners;
    }

    private ArrayNode channelState()
    {
        ArrayNode channels = MAPPER.createArrayNode();

        for(ChannelAdministrationService.ChannelSummary channel: mServices.channels().currentCatalog().channels())
        {
            if(channel.configurationId() == null)
            {
                continue;
            }

            ObjectNode node = channels.addObject();
            node.put("id", mChannelIds.number(channel.configurationId()));
            node.put("name", text(channel.name()));
            node.put("system", text(channel.system()));
            node.put("site", text(channel.site()));
            node.put("decoder", text(channel.protocolLabel()));
            node.put("autoStart", channel.autoStartOrder() != null);
            node.put("processing", channel.processingState() == ChannelAdministrationService.ProcessingState.RUNNING);
            ArrayNode frequencies = node.putArray("frequencies");
            channel.frequenciesHz().forEach(frequencies::add);
        }

        return channels;
    }

    private ArrayNode streamState()
    {
        ArrayNode streams = MAPPER.createArrayNode();

        for(ConfiguredBroadcast configured: snapshotBroadcasts())
        {
            BroadcastConfiguration configuration = configured.getBroadcastConfiguration();

            if(!(configuration instanceof ThinlineRadioConfiguration) &&
                !(configuration instanceof ThinlineRadioCoreConfiguration))
            {
                continue;
            }

            RdioScannerConfiguration rdio = (RdioScannerConfiguration)configuration;
            BroadcastState state = configured.getBroadcastState();
            ObjectNode node = streams.addObject();
            node.put("name", rdio.getName());
            node.put("system", rdio.getSystemID());
            node.put("enabled", rdio.isEnabled());
            node.put("kind", rdio instanceof ThinlineRadioCoreConfiguration ? "Core" : "Upload");
            node.put("state", state == null ? "" : state.name());
            node.put("stateLabel", state == null ? "" : state.toString());
        }

        return streams;
    }

    private ArrayNode streamTypes()
    {
        ArrayNode types = MAPPER.createArrayNode();

        for(StreamingConfigurationCodec.Provider provider: StreamingConfigurationCodec.providers())
        {
            ObjectNode node = types.addObject();
            node.put("value", provider.id());
            node.put("label", provider.label());
        }

        return types;
    }

    private Result setTunerEnabled(String tunerId, boolean enabled)
    {
        DiscoveredTuner tuner = findTuner(tunerId);

        if(tuner == null)
        {
            return Result.failed("Tuner not found");
        }

        TunerSettingsService.MutationResult result = mServices.tunerSettings().requestState(tuner,
            enabled ? DiscoveredTuner.OperatorState.LIVE : DiscoveredTuner.OperatorState.DISABLED);
        publishState();
        return mutation(result);
    }

    private Result setTunerSetting(String tunerId, String settingId, Object value)
    {
        DiscoveredTuner tuner = findTuner(tunerId);

        if(tuner == null)
        {
            return Result.failed("Tuner not found");
        }

        Result result = mutation(mServices.tunerSettings().set(tuner, settingId, value));
        publishState();
        return result;
    }

    private static Result mutation(TunerSettingsService.MutationResult result)
    {
        if(result == null || "applied".equals(result.status()) || "accepted".equals(result.status()))
        {
            return Result.success();
        }

        return Result.failed(result.message() == null ? "Tuner change failed" : result.message());
    }

    private Result setChannel(JsonNode command)
    {
        String configurationId = mChannelIds.configurationId(command.path("channelId").asInt(0));

        if(configurationId == null)
        {
            configurationId = findChannel(command.path("system").asText(""), command.path("site").asText(""),
                command.path("name").asText(""));
        }

        if(configurationId == null)
        {
            return Result.failed("Channel not found");
        }

        boolean start = command.path("enabled").asBoolean();
        ChannelAdministrationService.BatchResult batch = mServices.channels().setProcessing(List.of(configurationId),
            start);
        publishState();

        for(ChannelAdministrationService.LifecycleResult result: batch.results())
        {
            if(!result.success())
            {
                return Result.failed(result.message() == null ? "Channel change failed" : result.message());
            }
        }

        return Result.success();
    }

    private String findChannel(String system, String site, String name)
    {
        for(ChannelAdministrationService.ChannelSummary channel: mServices.channels().currentCatalog().channels())
        {
            if(text(channel.system()).equals(system) && text(channel.site()).equals(site) &&
                text(channel.name()).equals(name))
            {
                return channel.configurationId();
            }
        }

        return null;
    }

    /**
     * Starts or stops sending a tuner's spectrum.  One tuner at a time; starting another stops the first.
     */
    private synchronized Result spectrum(String tunerId, boolean enabled)
    {
        closeSpectrum();

        if(!enabled)
        {
            return Result.success();
        }

        DiscoveredTuner discovered = findTuner(tunerId);

        if(discovered == null || !discovered.hasTuner())
        {
            return Result.failed("Tuner is not running");
        }

        TunerDiagnosticService spectrum = mServices.tunerSpectrum();

        if(spectrum == null)
        {
            return Result.failed("Spectrum is not available");
        }

        String targetId = spectrum.targetIdFor(discovered.getTuner());
        TunerDiagnosticService.OpenResult opened = targetId == null ? null : spectrum.tryOpen(targetId);

        if(opened == null || opened.status() != TunerDiagnosticService.OpenStatus.OPEN || opened.session() == null)
        {
            return Result.failed(opened == null ? "Tuner is not running" :
                "Spectrum is not available: " + opened.status().name().toLowerCase());
        }

        TunerDiagnosticService.Session session = opened.session();
        mSpectrumSession = session;
        Thread thread = new Thread(() -> streamSpectrum(discovered, session), "thinline-spectrum");
        thread.setDaemon(true);
        mSpectrumThread = thread;
        thread.start();
        return Result.success();
    }

    private void streamSpectrum(DiscoveredTuner discovered, TunerDiagnosticService.Session session)
    {
        long lastSent = 0;

        try
        {
            while(!session.isClosed() && mSpectrumSession == session)
            {
                TunerDiagnosticService.SpectrumValues values = session.pollSpectrum(Duration.ofSeconds(1));
                long now = System.currentTimeMillis();

                if(values == null || values.decibels().length == 0 || now - lastSent < SPECTRUM_INTERVAL_MS)
                {
                    continue;
                }

                lastSent = now;
                sendSpectrum(discovered, values);
            }
        }
        catch(InterruptedException e)
        {
            Thread.currentThread().interrupt();
        }
        catch(Exception e)
        {
            mLog.debug("Thinline Radio spectrum stopped", e);
        }
    }

    private void sendSpectrum(DiscoveredTuner discovered, TunerDiagnosticService.SpectrumValues values)
    {
        float[] bins = values.decibels();
        int width = Math.min(SPECTRUM_BINS, bins.length);
        ArrayNode packed = MAPPER.createArrayNode();

        for(int column = 0; column < width; column++)
        {
            int from = (int)((long)column * bins.length / width);
            int to = Math.max(from + 1, (int)((long)(column + 1) * bins.length / width));
            float peak = -Float.MAX_VALUE;

            for(int index = from; index < to && index < bins.length; index++)
            {
                peak = Math.max(peak, bins[index]);
            }

            packed.add(Math.round(Math.max(-160f, Math.min(0f, peak)) * 10f) / 10f);
        }

        ObjectNode body = MAPPER.createObjectNode();
        body.put("type", "spectrum");
        body.put("tunerId", text(discovered.getId()));
        body.put("format", "db");
        body.put("centerHz", values.centerFrequencyHz());
        body.put("bandwidthHz", values.sampleRateHz());
        Tuner tuner = discovered.hasTuner() ? discovered.getTuner() : null;
        body.set("channels", tuner == null ? MAPPER.createArrayNode() : spectrumChannels(tuner));
        body.set("bins", packed);
        mSender.accept(body);
    }

    private ArrayNode spectrumChannels(Tuner tuner)
    {
        ArrayNode markers = MAPPER.createArrayNode();
        List<Channel> channels;

        try
        {
            channels = new ArrayList<>();

            for(Channel channel: new ArrayList<>(mServices.channelModel().getChannels()))
            {
                if(channel != null && mServices.channelProcessingManager().getProcessingChain(channel) != null)
                {
                    channels.add(channel);
                }
            }
        }
        catch(Exception e)
        {
            channels = List.of();
        }

        try
        {
            for(TunerChannel tunerChannel: new ArrayList<>(tuner.getChannelSourceManager().getTunerChannels()))
            {
                ObjectNode marker = markers.addObject();
                marker.put("frequencyHz", tunerChannel.getFrequency());
                marker.put("bandwidthHz", tunerChannel.getBandwidth());
                String label = "";

                for(Channel channel: channels)
                {
                    if(channel != null && !channel.isTrafficChannel() &&
                        channel.getFrequencyList().contains(tunerChannel.getFrequency()))
                    {
                        label = text(channel.getName());
                        break;
                    }
                }

                marker.put("label", label.isEmpty() ? "Traffic" : label);
                marker.put("control", !label.isEmpty());
            }
        }
        catch(Exception e)
        {
            //The tuner's channels can change while they're read
        }

        return markers;
    }

    synchronized void closeSpectrum()
    {
        TunerDiagnosticService.Session session = mSpectrumSession;
        mSpectrumSession = null;

        if(session != null)
        {
            try
            {
                session.close();
            }
            catch(Exception e)
            {
                mLog.debug("Unable to close Thinline Radio spectrum", e);
            }
        }

        Thread thread = mSpectrumThread;
        mSpectrumThread = null;

        if(thread != null)
        {
            thread.interrupt();
        }
    }

    /**
     * Sends the tuner's settings as VCE describes them in its tuner settings page.
     */
    private Result tunerSettings(String tunerId)
    {
        DiscoveredTuner tuner = findTuner(tunerId);

        if(tuner == null)
        {
            return Result.failed("Tuner not found");
        }

        ArrayNode fields = MAPPER.createArrayNode();

        for(TunerSettingCatalog.SettingDescriptor setting: mServices.tunerSettings().describe(tuner))
        {
            ObjectNode field = fields.addObject();
            field.put("name", setting.id());
            field.put("label", setting.unit() == null || setting.unit().isBlank() ? setting.label() :
                setting.label() + " (" + setting.unit() + ")");
            field.put("readOnly", !setting.editable());

            if(setting.options() != null && !setting.options().isEmpty())
            {
                field.put("kind", "enum");
                field.put("value", setting.value() == null ? "" : String.valueOf(setting.value()));
                ArrayNode options = field.putArray("options");

                for(TunerSettingCatalog.Option option: setting.options())
                {
                    ObjectNode node = options.addObject();
                    node.put("value", String.valueOf(option.value()));
                    node.put("label", option.label());
                }
            }
            else
            {
                field.put("kind", switch(setting.kind())
                {
                    case "boolean" -> "boolean";
                    case "decimal" -> "number";
                    case "integer" -> "integer";
                    default -> "text";
                });
                field.set("value", MAPPER.valueToTree(setting.value()));
            }

            if(setting.minimum() != null)
            {
                field.put("minimum", setting.minimum().doubleValue());
            }

            if(setting.maximum() != null)
            {
                field.put("maximum", setting.maximum().doubleValue());
            }

            if(setting.unavailableReason() != null)
            {
                field.put("help", setting.unavailableReason());
            }
        }

        Tuner running = tuner.hasTuner() ? tuner.getTuner() : null;
        mSender.accept(settingsMessage("tuner", tunerId, running == null ? tunerId : running.getPreferredName(),
            fields));
        return Result.success();
    }

    /**
     * Applies each changed tuner setting in turn, as the VCE tuner settings page does, and stops at the first one the
     * tuner refuses.
     */
    private Result saveTunerSettings(String tunerId, JsonNode values)
    {
        DiscoveredTuner tuner = findTuner(tunerId);

        if(tuner == null)
        {
            return Result.failed("Tuner not found");
        }

        Map<String,TunerSettingCatalog.SettingDescriptor> current = new LinkedHashMap<>();

        for(TunerSettingCatalog.SettingDescriptor setting: mServices.tunerSettings().describe(tuner))
        {
            current.put(setting.id(), setting);
        }

        Result result = Result.success();

        for(Iterator<Map.Entry<String,JsonNode>> entries = values.fields(); entries.hasNext(); )
        {
            Map.Entry<String,JsonNode> entry = entries.next();
            TunerSettingCatalog.SettingDescriptor setting = current.get(entry.getKey());

            if(setting == null || !setting.editable())
            {
                continue;
            }

            Object value = tunerValue(setting, entry.getValue());

            if(Objects.equals(String.valueOf(value), String.valueOf(setting.value())))
            {
                continue;
            }

            result = mutation(mServices.tunerSettings().set(tuner, setting.id(), value));

            if(!result.ok())
            {
                break;
            }
        }

        tunerSettings(tunerId);
        publishState();
        return result;
    }

    private static Object tunerValue(TunerSettingCatalog.SettingDescriptor setting, JsonNode node)
    {
        if(setting.options() != null && !setting.options().isEmpty())
        {
            String wanted = node.asText("");

            for(TunerSettingCatalog.Option option: setting.options())
            {
                if(String.valueOf(option.value()).equals(wanted))
                {
                    return option.value();
                }
            }

            return wanted;
        }

        return switch(setting.kind())
        {
            case "boolean" -> node.asBoolean();
            case "decimal" -> node.asDouble();
            case "integer" -> node.asLong();
            default -> node.asText("");
        };
    }

    private Result setStreamEnabled(String name, boolean enabled)
    {
        BroadcastConfiguration configuration = findStream(name);

        if(configuration == null)
        {
            return Result.failed("Stream not found");
        }

        StreamingAdministrationService.Entry entry = mServices.streams().get(configuration.getConfigurationId());
        mServices.streams().save(configuration.getConfigurationId(), configuration.getBroadcastServerType().name(),
            Map.of("enabled", enabled), entry.editRevision());
        publishState();
        return Result.success();
    }

    /**
     * Sends a stream's settings as the VCE streaming editor describes them.  Saved passwords and keys are never
     * sent; a blank secret field leaves the saved one as it is.
     */
    private Result streamSettings(String name)
    {
        BroadcastConfiguration configuration = findStream(name);

        if(configuration == null)
        {
            return Result.failed("Stream not found");
        }

        StreamingAdministrationService.Entry entry = mServices.streams().get(configuration.getConfigurationId());
        StreamingConfigurationCodec.Provider provider = provider(entry.destination().provider());
        ArrayNode fields = MAPPER.createArrayNode();

        if(provider != null)
        {
            for(StreamingConfigurationCodec.Field definition: provider.fields())
            {
                Object value = entry.destination().settings().get(definition.key());
                ObjectNode field = fields.addObject();
                field.put("name", definition.key());
                field.put("label", definition.label());
                field.put("readOnly", false);

                switch(definition.type())
                {
                    case "boolean" ->
                    {
                        field.put("kind", "boolean");
                        field.put("value", Boolean.TRUE.equals(value));
                    }
                    case "number" ->
                    {
                        field.put("kind", "integer");
                        field.set("value", MAPPER.valueToTree(value));
                        field.put("minimum", definition.minimum());
                        field.put("maximum", definition.maximum());
                    }
                    case "select" ->
                    {
                        field.put("kind", "enum");
                        field.put("value", value == null ? "" : value.toString());
                        ArrayNode options = field.putArray("options");

                        for(String choice: definition.choices())
                        {
                            ObjectNode option = options.addObject();
                            option.put("value", choice);
                            option.put("label", choice);
                        }
                    }
                    case "password" ->
                    {
                        field.put("kind", "text");
                        field.put("value", "");
                        field.put("secret", true);
                        field.put("help", entry.destination().configuredCredentials().contains(definition.key()) ?
                            "Saved. Enter a new value to replace it." : "Not set");
                    }
                    default ->
                    {
                        field.put("kind", "text");
                        field.put("value", value == null ? "" : value.toString());
                    }
                }
            }
        }

        ObjectNode message = settingsMessage("stream", name, name, fields);
        message.put("streamType", entry.destination().provider());
        mSender.accept(message);
        return Result.success();
    }

    private Result saveStreamSettings(String name, JsonNode values)
    {
        BroadcastConfiguration configuration = findStream(name);

        if(configuration == null)
        {
            return Result.failed("Stream not found");
        }

        StreamingAdministrationService.Entry entry = mServices.streams().get(configuration.getConfigurationId());
        StreamingConfigurationCodec.Provider provider = provider(entry.destination().provider());
        Map<String,Object> changes = new LinkedHashMap<>();

        if(provider != null)
        {
            for(StreamingConfigurationCodec.Field definition: provider.fields())
            {
                JsonNode node = values.get(definition.key());

                if(node == null || node.isNull())
                {
                    continue;
                }

                Object value = switch(definition.type())
                {
                    case "boolean" -> node.asBoolean();
                    case "number" -> node.asLong();
                    default -> node.asText("");
                };

                if("password".equals(definition.type()) && value.toString().isEmpty())
                {
                    continue;
                }

                changes.put(definition.key(), value);
            }
        }

        mServices.streams().save(configuration.getConfigurationId(), entry.destination().provider(), changes,
            entry.editRevision());
        String renamed = changes.get("name") instanceof String text && !text.isBlank() ? text : name;
        streamSettings(renamed);
        publishState();
        return Result.success();
    }

    private Result addStream(String type, String name)
    {
        String trimmed = name == null ? "" : name.trim();

        if(trimmed.isEmpty())
        {
            return Result.failed("Stream needs a name");
        }

        if(provider(type) == null)
        {
            return Result.failed("Choose a stream type");
        }

        if(findStream(trimmed) != null)
        {
            return Result.failed("A stream with that name already exists");
        }

        mServices.streams().save(null, type, Map.of("name", trimmed, "enabled", false), null);
        streamSettings(trimmed);
        publishState();
        return Result.success();
    }

    private Result deleteStream(String name)
    {
        BroadcastConfiguration configuration = findStream(name);

        if(configuration == null)
        {
            return Result.failed("Stream not found");
        }

        StreamingAdministrationService.Entry entry = mServices.streams().get(configuration.getConfigurationId());
        mServices.streams().delete(configuration.getConfigurationId(), entry.editRevision());
        publishState();
        return Result.success();
    }

    private BroadcastConfiguration findStream(String name)
    {
        for(ConfiguredBroadcast configured: snapshotBroadcasts())
        {
            BroadcastConfiguration configuration = configured.getBroadcastConfiguration();

            if(configuration != null && Objects.equals(configuration.getName(), name))
            {
                return configuration;
            }
        }

        return null;
    }

    private static StreamingConfigurationCodec.Provider provider(String id)
    {
        for(StreamingConfigurationCodec.Provider provider: StreamingConfigurationCodec.providers())
        {
            if(provider.id().equals(id))
            {
                return provider;
            }
        }

        return null;
    }

    private Result preferences()
    {
        ObjectNode body = MAPPER.createObjectNode();
        body.put("type", "settings");
        body.put("scope", "preferences");
        ArrayNode sections = body.putArray("sections");

        for(Map.Entry<String,Preference> entry: preferenceSections().entrySet())
        {
            try
            {
                ArrayNode fields = ThinlineRadioSettings.describe(entry.getValue(), Set.of(), PREFERENCE_HIDDEN, true);

                if(fields.isEmpty())
                {
                    continue;
                }

                ObjectNode section = sections.addObject();
                section.put("id", entry.getKey());
                section.put("title", ThinlineRadioSettings.label(entry.getKey().replace("Preference", "")));
                section.set("fields", fields);
            }
            catch(Exception e)
            {
                mLog.debug("Unable to describe preference " + entry.getKey(), e);
            }
        }

        mSender.accept(body);
        return Result.success();
    }

    private Result savePreferences(String section, JsonNode values)
    {
        Preference preference = preferenceSections().get(section);

        if(preference == null)
        {
            return Result.failed("Preference section not found");
        }

        Result result;

        try
        {
            ThinlineRadioSettings.apply(preference, values, Set.of(), PREFERENCE_HIDDEN);
            result = Result.success();
        }
        catch(Exception e)
        {
            result = Result.failed(e, "Preference change failed");
        }

        preferences();
        return result;
    }

    /**
     * Preference pages the admin page may edit, keyed by class name.  Thinline Radio's own settings (URL, key and
     * remote permissions) are left out, so the server can't widen its own access.
     */
    private Map<String,Preference> preferenceSections()
    {
        Map<String,Preference> sections = new LinkedHashMap<>();
        UserPreferences preferences = mServices.preferences();

        for(Method method: UserPreferences.class.getMethods())
        {
            if(method.getParameterCount() != 0 || !Preference.class.isAssignableFrom(method.getReturnType()))
            {
                continue;
            }

            try
            {
                Preference preference = (Preference)method.invoke(preferences);

                if(preference == null || preference instanceof ThinlineRadioPreference)
                {
                    continue;
                }

                sections.put(preference.getClass().getSimpleName(), preference);
            }
            catch(Exception e)
            {
                //A preference page that can't be read is left out
            }
        }

        return sections;
    }

    private static ObjectNode settingsMessage(String scope, String id, String title, ArrayNode fields)
    {
        ObjectNode body = MAPPER.createObjectNode();
        body.put("type", "settings");
        body.put("scope", scope);
        body.put("id", id);
        body.put("title", title == null ? id : title);
        body.set("fields", fields);
        return body;
    }

    private DiscoveredTuner findTuner(String tunerId)
    {
        for(DiscoveredTuner tuner: snapshotTuners())
        {
            if(tunerId.equals(tuner.getId()))
            {
                return tuner;
            }
        }

        return null;
    }

    private List<DiscoveredTuner> snapshotTuners()
    {
        try
        {
            return mServices.tunerManager().getDiscoveredTunerRegistry().snapshot();
        }
        catch(Exception e)
        {
            return List.of();
        }
    }

    private List<ConfiguredBroadcast> snapshotBroadcasts()
    {
        try
        {
            return new ArrayList<>(mServices.broadcastModel().getConfiguredBroadcasts());
        }
        catch(Exception e)
        {
            return List.of();
        }
    }

    static String text(String value)
    {
        return value == null ? "" : value;
    }
}
