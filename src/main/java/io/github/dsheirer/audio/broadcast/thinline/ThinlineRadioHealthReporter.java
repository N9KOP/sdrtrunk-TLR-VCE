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
import io.github.dsheirer.application.ApplicationInfo;
import io.github.dsheirer.audio.broadcast.AbstractAudioBroadcaster;
import io.github.dsheirer.audio.broadcast.BroadcastConfiguration;
import io.github.dsheirer.audio.broadcast.BroadcastModel;
import io.github.dsheirer.audio.broadcast.BroadcastState;
import io.github.dsheirer.audio.broadcast.ConfiguredBroadcast;
import io.github.dsheirer.audio.broadcast.rdioscanner.RdioScannerConfiguration;
import io.github.dsheirer.channel.metadata.ChannelMetadata;
import io.github.dsheirer.channel.state.AbstractChannelState;
import io.github.dsheirer.channel.state.State;
import io.github.dsheirer.controller.channel.Channel;
import io.github.dsheirer.controller.channel.ChannelModel;
import io.github.dsheirer.controller.channel.ChannelProcessingManager;
import io.github.dsheirer.identifier.decoder.ChannelStateIdentifier;
import io.github.dsheirer.module.ProcessingChain;
import io.github.dsheirer.module.decode.DecoderType;
import io.github.dsheirer.preference.UserPreferences;
import io.github.dsheirer.preference.thinline.ThinlineRadioPreference;
import io.github.dsheirer.source.tuner.Tuner;
import io.github.dsheirer.source.tuner.manager.DiscoveredTuner;
import io.github.dsheirer.source.tuner.manager.TunerManager;
import io.github.dsheirer.source.tuner.manager.TunerStatus;
import io.github.dsheirer.util.ThreadPool;
import java.net.URI;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reports site health to Thinline Radio for each Thinline Radio Core stream that has site health turned on.
 *
 * <p>The URL, site key and alert choices come from the Core stream configuration.  Core streams that share a Thinline
 * Radio server send one report, using the first stream's settings.  When the Thinline Radio site defaults have site
 * health turned on, they report too, for their server, unless a Core stream already reports there.</p>
 *
 * <p>Reports go over the Core stream's websocket: the site report (tuners, channels and Thinline Radio streams) and a
 * check-in for each Thinline Radio upload stream on the same server.  A report is sent every 30 seconds, sooner when
 * something changes, and when the server asks for one.  A trunking channel counts as control-lost after 30 seconds
 * outside the CONTROL state.</p>
 */
public class ThinlineRadioHealthReporter
{
    private static final Logger mLog = LoggerFactory.getLogger(ThinlineRadioHealthReporter.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String CALL_UPLOAD_PATH = "/api/call-upload";
    private static final String SOCKET_PATH = "/api/sdrtrunk";
    private static final long CONTROL_LOST_AFTER_MS = 30_000;
    private static final long POST_INTERVAL_MS = 30_000;
    private static final long MIN_POST_GAP_MS = 10_000;
    private static final EnumSet<DecoderType> TRUNKING_DECODERS = EnumSet.of(DecoderType.DMR, DecoderType.MPT1327,
        DecoderType.NXDN, DecoderType.P25_PHASE1, DecoderType.P25_PHASE2);

    private final BroadcastModel mBroadcastModel;
    private final ChannelModel mChannelModel;
    private final ChannelProcessingManager mChannelProcessingManager;
    private final TunerManager mTunerManager;
    private final UserPreferences mUserPreferences;
    private final long mStartedAt = System.currentTimeMillis();
    private final Map<String,Site> mSites = new HashMap<>();
    private final Map<String,Long> mLastControlSeen = new HashMap<>();
    private final Set<String> mKnownTrunked = new HashSet<>();
    private ScheduledFuture<?> mFuture;
    private volatile ThinlineRadioServices mRemoteServices;
    private volatile ThinlineRadioRemoteDesktop.Factory mDesktopFactory;

    /**
     * Where a site report goes and which alerts the server should raise.
     */
    record Settings(String siteKey, boolean alertTuner, boolean alertControl, boolean alertOverflow,
                    boolean alertOffline, boolean alertUploader)
    {
        static Settings of(ThinlineRadioCoreConfiguration core, String siteKey)
        {
            return new Settings(siteKey, core.isAlertTuner(), core.isAlertControl(), core.isAlertOverflow(),
                core.isAlertOffline(), core.isAlertUploader());
        }

        static Settings of(ThinlineRadioPreference defaults)
        {
            return new Settings(ThinlineRadioHealthReporter.siteKey(defaults.getApiKey()), defaults.isAlertTuner(),
                defaults.isAlertControl(), defaults.isAlertOverflow(), defaults.isAlertOffline(), defaults.isAlertUploader());
        }
    }

    /**
     * Constructs an instance
     * @param broadcastModel for the Thinline Radio stream configurations and states
     * @param channelModel for the configured channels
     * @param channelProcessingManager for the channel processing states
     * @param tunerManager for the tuner states
     * @param userPreferences for the Thinline Radio site defaults
     */
    public ThinlineRadioHealthReporter(BroadcastModel broadcastModel, ChannelModel channelModel,
                                       ChannelProcessingManager channelProcessingManager, TunerManager tunerManager,
                                       UserPreferences userPreferences)
    {
        mBroadcastModel = broadcastModel;
        mChannelModel = channelModel;
        mChannelProcessingManager = channelProcessingManager;
        mTunerManager = tunerManager;
        mUserPreferences = userPreferences;
    }

    /**
     * Gives remote control the receiver services it works through.  Until this is called, remote commands other
     * than report are answered as unavailable.
     */
    public void setRemoteServices(ThinlineRadioServices services)
    {
        mRemoteServices = services;
    }

    /**
     * Sets how remote desktop is made, when VCE runs with a window.
     */
    public void setDesktopFactory(ThinlineRadioRemoteDesktop.Factory factory)
    {
        mDesktopFactory = factory;
    }

    /**
     * Starts checking the Core streams and reporting every 5 seconds.
     */
    public synchronized void start()
    {
        if(mFuture == null)
        {
            mFuture = ThreadPool.SCHEDULED.scheduleAtFixedRate(this::tick, 5, 5, TimeUnit.SECONDS);
        }
    }

    /**
     * Stops reporting, and tells each server that this site stopped reporting so it doesn't raise an offline alert.
     */
    public synchronized void stop()
    {
        if(mFuture != null)
        {
            mFuture.cancel(false);
            mFuture = null;
        }

        synchronized(mSites)
        {
            List<ConfiguredBroadcast> broadcasts = snapshotBroadcasts();
            mSites.values().forEach(site -> site.dispose(broadcasts));
            mSites.clear();
        }
    }

    private void tick()
    {
        try
        {
            synchronized(mSites)
            {
                List<ConfiguredBroadcast> broadcasts = snapshotBroadcasts();
                Map<String,Settings> wanted = wantedSites(broadcasts);

                mSites.entrySet().removeIf(entry -> {
                    if(wanted.containsKey(entry.getKey()))
                    {
                        return false;
                    }

                    entry.getValue().dispose(broadcasts);
                    return true;
                });

                if(wanted.isEmpty())
                {
                    return;
                }

                ObjectNode channels = channelReport();
                ObjectNode tuners = tunerReport();

                for(Map.Entry<String,Settings> entry: wanted.entrySet())
                {
                    mSites.computeIfAbsent(entry.getKey(), Site::new).update(entry.getValue(), broadcasts, channels,
                        tuners);
                }
            }
        }
        catch(Exception e)
        {
            mLog.warn("Thinline Radio health report failed", e);
        }
    }

    /**
     * Servers to report to, with the settings of the first Core stream that reports to each, then the site defaults.
     */
    private Map<String,Settings> wantedSites(List<ConfiguredBroadcast> broadcasts)
    {
        Map<String,Settings> wanted = new LinkedHashMap<>();
        ThinlineRadioPreference defaults = mUserPreferences == null ? null :
            mUserPreferences.getThinlineRadioPreference();

        for(ConfiguredBroadcast configured: broadcasts)
        {
            if(configured.getBroadcastConfiguration() instanceof ThinlineRadioCoreConfiguration core &&
                core.isEnabled() && core.isSiteHealth())
            {
                String key = ThinlineRadioCoreBroadcaster.siteKey(core, defaults);
                String server = ThinlineRadioCoreBroadcaster.server(core, defaults);

                if(server != null && !key.isBlank())
                {
                    wanted.putIfAbsent(server, Settings.of(core, key));
                }
            }
        }

        if(defaults != null && defaults.isEnabled())
        {
            String server = serverUrl(defaults.getUrl());

            if(server != null && !siteKey(defaults.getApiKey()).isBlank())
            {
                wanted.putIfAbsent(server, Settings.of(defaults));
            }
        }

        return wanted;
    }

    /**
     * Site health reporting to one Thinline Radio server.
     */
    private class Site
    {
        private final String mServer;
        private final ThinlineRadioEndpoint mEndpoint = new ThinlineRadioEndpoint(this::onCommand, null);
        //Remote commands run one at a time, off the websocket's thread, since a save can wait on the receiver
        private final ExecutorService mCommands = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "thinline-remote");
            thread.setDaemon(true);
            return thread;
        });
        private ThinlineRadioControl mControl;
        private ThinlineRadioRemoteDesktop mDesktop;
        private final AtomicBoolean mReportNow = new AtomicBoolean();
        private final Set<String> mReportingUploads = new HashSet<>();
        private Settings mSettings;
        private boolean mReporting;
        private long mLastPostAt;
        private String mLastSignature = "";

        Site(String server)
        {
            mServer = server;
        }

        void update(Settings settings, List<ConfiguredBroadcast> broadcasts, ObjectNode channels, ObjectNode tuners)
        {
            if(mSettings != null && !mSettings.siteKey().equals(settings.siteKey()))
            {
                stop(broadcasts);
            }

            mSettings = settings;
            mEndpoint.ensure(socketUrl(mServer), settings.siteKey());
            enforcePermissions();

            if(!mEndpoint.isReady())
            {
                return;
            }

            List<ConfiguredBroadcast> uploads = uploadStreams(broadcasts);
            StringBuilder signature = new StringBuilder();
            signature.append(channels.path("signature").asText(""));
            signature.append('|').append(tuners.path("signature").asText(""));
            signature.append('|').append(siteAlerts()).append(uploadAlerts());
            boolean needStop = mReportNow.getAndSet(false);

            for(ConfiguredBroadcast configured: uploads)
            {
                BroadcastConfiguration upload = configured.getBroadcastConfiguration();
                BroadcastState state = configured.getBroadcastState();
                signature.append('|').append(upload.getConfigurationId()).append(':')
                    .append(state == null ? "" : state.name());

                if(!isActive(upload) && mReportingUploads.contains(upload.getConfigurationId()))
                {
                    needStop = true;
                }
            }

            long now = System.currentTimeMillis();
            boolean intervalElapsed = mLastPostAt == 0 || now - mLastPostAt >= POST_INTERVAL_MS;
            boolean changed = !signature.toString().equals(mLastSignature);
            boolean gapElapsed = mLastPostAt == 0 || now - mLastPostAt >= MIN_POST_GAP_MS;

            if(!needStop && !intervalElapsed && !(changed && gapElapsed))
            {
                return;
            }

            boolean posted = false;

            for(ConfiguredBroadcast configured: uploads)
            {
                BroadcastConfiguration upload = configured.getBroadcastConfiguration();

                if(isActive(upload))
                {
                    if(sendUpload(configured, true))
                    {
                        mReportingUploads.add(upload.getConfigurationId());
                        posted = true;
                    }
                }
                else if(mReportingUploads.remove(upload.getConfigurationId()))
                {
                    sendUpload(configured, false);
                    posted = true;
                }
            }

            if(sendSite(true, tuners.withArray("tuners"), channels.withArray("channels"), broadcasts))
            {
                mReporting = true;
                posted = true;
            }

            if(posted)
            {
                mLastSignature = signature.toString();
            }

            if(posted || intervalElapsed || changed)
            {
                mLastPostAt = now;
            }
        }

        /**
         * Stops reporting to this server for good, and ends its remote command thread.
         */
        void dispose(List<ConfiguredBroadcast> broadcasts)
        {
            stop(broadcasts);
            mCommands.shutdownNow();
        }

        /**
         * Tells the server that the site and its upload streams stopped reporting, and closes the websocket.
         */
        void stop(List<ConfiguredBroadcast> broadcasts)
        {
            if(mSettings != null)
            {
                for(ConfiguredBroadcast configured: uploadStreams(broadcasts))
                {
                    if(mReportingUploads.contains(configured.getBroadcastConfiguration().getConfigurationId()))
                    {
                        sendUpload(configured, false);
                    }
                }

                if(mReporting)
                {
                    sendSite(false, null, null, broadcasts);
                }
            }

            mReportingUploads.clear();
            mReporting = false;
            mLastPostAt = 0;
            mLastSignature = "";
            closeRemote();
            mEndpoint.close();
        }

        private void onCommand(JsonNode command)
        {
            String name = command.path("command").asText("");

            //Core streams answer for their own calls
            if(name.isBlank() || "uploadCall".equals(name) || "discardCall".equals(name))
            {
                return;
            }

            if("report".equals(name))
            {
                mReportNow.set(true);
                reply(command, true, "");
                return;
            }

            try
            {
                mCommands.execute(() -> remoteCommand(command));
            }
            catch(RejectedExecutionException e)
            {
                //The site stopped reporting
            }
        }

        /**
         * Runs a remote control command once its permission is checked.  Turning remote desktop or spectrum off is
         * always allowed.
         */
        private void remoteCommand(JsonNode command)
        {
            String name = command.path("command").asText("");
            ThinlineRadioPreference.Remote needed = requiredRemote(name, command);
            ThinlineRadioPreference preference = mUserPreferences == null ? null :
                mUserPreferences.getThinlineRadioPreference();

            if(needed != null && (preference == null || !preference.isRemoteAllowed(needed)))
            {
                if(!"desktopInput".equals(name))
                {
                    reply(command, false, "This site does not allow it: " + needed);
                }

                return;
            }

            ThinlineRadioControl control = control();

            if(control == null)
            {
                if(!"desktopInput".equals(name))
                {
                    reply(command, false, "Remote control is not available yet");
                }

                return;
            }

            switch(name)
            {
                case "desktop" ->
                {
                    ThinlineRadioRemoteDesktop desktop = desktop();
                    boolean enabled = command.path("enabled").asBoolean();

                    if(enabled && !desktop.isAvailable())
                    {
                        reply(command, false, "VCE is running without a desktop window");
                        return;
                    }

                    mLog.info("Thinline Radio remote desktop {} for {}", enabled ? "opened" : "closed", mServer);
                    desktop.setEnabled(enabled);
                    reply(command, true, "");
                }
                case "desktopInput" -> desktop().input(command);
                default ->
                {
                    if(needed != null)
                    {
                        mLog.info("Thinline Radio remote command [{}] from {}", name, mServer);
                    }

                    ThinlineRadioControl.Result result = control.handle(command);
                    reply(command, result.ok(), result.error());
                }
            }
        }

        private synchronized ThinlineRadioControl control()
        {
            ThinlineRadioServices services = mRemoteServices;

            if(mControl == null && services != null)
            {
                mControl = new ThinlineRadioControl(services, mEndpoint::send, this::remotePermissions);
            }

            return mControl;
        }

        private synchronized ThinlineRadioRemoteDesktop desktop()
        {
            if(mDesktop == null)
            {
                ThinlineRadioRemoteDesktop.Factory factory = mDesktopFactory;

                if(factory == null)
                {
                    return ThinlineRadioRemoteDesktop.NONE;
                }

                mDesktop = factory.create(mEndpoint::trySend, mEndpoint::isReady);
            }

            return mDesktop;
        }

        /**
         * Closes remote desktop and spectrum as soon as their permission is taken away.
         */
        private synchronized void enforcePermissions()
        {
            ThinlineRadioPreference preference = mUserPreferences == null ? null :
                mUserPreferences.getThinlineRadioPreference();

            if(mDesktop != null && (preference == null ||
                !preference.isRemoteAllowed(ThinlineRadioPreference.Remote.DESKTOP)))
            {
                mDesktop.setEnabled(false);
            }

            if(mControl != null && (preference == null ||
                !preference.isRemoteAllowed(ThinlineRadioPreference.Remote.SPECTRUM)))
            {
                mControl.closeSpectrum();
            }
        }

        private synchronized void closeRemote()
        {
            if(mControl != null)
            {
                mControl.stop();
                mControl = null;
            }

            if(mDesktop != null)
            {
                mDesktop.setEnabled(false);
                mDesktop = null;
            }
        }

        private ObjectNode remotePermissions()
        {
            ObjectNode permissions = MAPPER.createObjectNode();
            ThinlineRadioPreference preference = mUserPreferences == null ? null :
                mUserPreferences.getThinlineRadioPreference();

            for(ThinlineRadioPreference.Remote remote: ThinlineRadioPreference.Remote.values())
            {
                permissions.put(remote.key(), preference != null && preference.isRemoteAllowed(remote));
            }

            return permissions;
        }

        private void reply(JsonNode command, boolean ok, String error)
        {
            ObjectNode result = MAPPER.createObjectNode();
            result.put("type", "result");
            result.put("id", command.path("id").asText(""));
            result.put("command", command.path("command").asText(""));
            result.put("ok", ok);
            result.put("error", error == null ? "" : error);
            mEndpoint.send(result);
        }

        /**
         * Thinline Radio upload streams that upload to this server.
         */
        private List<ConfiguredBroadcast> uploadStreams(List<ConfiguredBroadcast> broadcasts)
        {
            List<ConfiguredBroadcast> uploads = new ArrayList<>();

            for(ConfiguredBroadcast configured: broadcasts)
            {
                if(configured.getBroadcastConfiguration() instanceof ThinlineRadioConfiguration upload &&
                    mServer.equals(serverUrl(upload.getHost())))
                {
                    uploads.add(configured);
                }
            }

            return uploads;
        }

        private boolean sendUpload(ConfiguredBroadcast configured, boolean reporting)
        {
            ThinlineRadioConfiguration upload = (ThinlineRadioConfiguration)configured.getBroadcastConfiguration();

            if(siteKey(upload.getApiKey()).isBlank())
            {
                return false;
            }

            ObjectNode body = reportBody(siteKey(upload.getApiKey()), upload.getSystemID(), reporting, "upload");
            body.put("type", "upload");
            body.set("uploader", uploaderReport(configured));
            body.set("alerts", uploadAlerts());
            return mEndpoint.isReady() && mEndpoint.send(body);
        }

        private boolean sendSite(boolean reporting, ArrayNode tuners, ArrayNode channels,
                                 List<ConfiguredBroadcast> broadcasts)
        {
            ObjectNode body = reportBody(mSettings.siteKey(), 0, reporting, "health");
            body.put("type", "health");
            body.set("alerts", siteAlerts());
            body.set("tuners", tuners == null ? MAPPER.createArrayNode() : tuners.deepCopy());
            body.set("channels", channels == null ? MAPPER.createArrayNode() : channels.deepCopy());
            body.set("streams", streamReport(broadcasts));
            return mEndpoint.isReady() && mEndpoint.send(body);
        }

        private ArrayNode siteAlerts()
        {
            ArrayNode alerts = MAPPER.createArrayNode();

            if(mSettings.alertTuner())
            {
                alerts.add("tuner_error");
            }

            if(mSettings.alertControl())
            {
                alerts.add("control_lost");
            }

            if(mSettings.alertOverflow())
            {
                alerts.add("sample_overflow");
            }

            if(mSettings.alertOffline())
            {
                alerts.add("offline");
            }

            return alerts;
        }

        private ArrayNode uploadAlerts()
        {
            ArrayNode alerts = MAPPER.createArrayNode();

            if(mSettings.alertUploader())
            {
                alerts.add("uploader_error");
            }

            return alerts;
        }

        /**
         * Thinline Radio upload and Core streams that send to this server.
         */
        private ArrayNode streamReport(List<ConfiguredBroadcast> broadcasts)
        {
            ArrayNode streams = MAPPER.createArrayNode();
            ThinlineRadioPreference defaults = mUserPreferences == null ? null :
                mUserPreferences.getThinlineRadioPreference();

            for(ConfiguredBroadcast configured: broadcasts)
            {
                BroadcastConfiguration configuration = configured.getBroadcastConfiguration();
                String server;

                if(configuration instanceof ThinlineRadioCoreConfiguration core)
                {
                    server = ThinlineRadioCoreBroadcaster.server(core, defaults);
                }
                else if(configuration instanceof ThinlineRadioConfiguration upload)
                {
                    server = serverUrl(upload.getHost());
                }
                else
                {
                    continue;
                }

                if(!mServer.equals(server))
                {
                    continue;
                }

                RdioScannerConfiguration rdio = (RdioScannerConfiguration)configuration;
                ObjectNode node = streams.addObject();
                BroadcastState state = configured.getBroadcastState();
                node.put("name", rdio.getName());
                node.put("system", rdio.getSystemID());
                node.put("enabled", rdio.isEnabled());
                node.put("kind", rdio instanceof ThinlineRadioCoreConfiguration ? "Core" : "Upload");
                node.put("state", state == null ? "" : state.name());
                node.put("stateLabel", state == null ? "" : state.toString());
                node.put("error", state != null && isUploaderError(state, configured.hasAudioBroadcaster()));
            }

            return streams;
        }
    }

    /**
     * Permission a remote command needs, or null when it only reads.  Turning remote desktop or spectrum off is
     * always allowed.
     */
    static ThinlineRadioPreference.Remote requiredRemote(String name, JsonNode command)
    {
        return switch(name)
        {
            case "desktop" -> command.path("enabled").asBoolean() ? ThinlineRadioPreference.Remote.DESKTOP : null;
            case "desktopInput" -> ThinlineRadioPreference.Remote.DESKTOP;
            case "spectrum" -> command.path("enabled").asBoolean() ? ThinlineRadioPreference.Remote.SPECTRUM : null;
            case "setTuner", "setPpm", "setFrequency", "saveTunerSettings" -> ThinlineRadioPreference.Remote.TUNERS;
            case "setChannel", "saveChannel", "addChannel", "deleteChannel", "cloneChannel", "saveChannelSettings" ->
                ThinlineRadioPreference.Remote.CHANNELS;
            case "saveAlias", "deleteAlias", "saveChannelMap", "deleteChannelMap" -> ThinlineRadioPreference.Remote.ALIASES;
            case "setStream", "saveStreamSettings", "addStream", "deleteStream", "setAliasStream", "setAliasStreamAll" ->
                ThinlineRadioPreference.Remote.STREAMS;
            case "savePreferences" -> ThinlineRadioPreference.Remote.PREFERENCES;
            default -> null;
        };
    }

    private static boolean isActive(BroadcastConfiguration configuration)
    {
        return configuration.isEnabled() && configuration.isValid();
    }

    private ObjectNode reportBody(String apiKey, int system, boolean reporting, String role)
    {
        ObjectNode body = MAPPER.createObjectNode();
        body.put("key", apiKey);
        body.put("system", system);
        body.put("reporting", reporting);
        body.put("role", role);
        body.put("version", ApplicationInfo.getDisplayName() + " " + ApplicationInfo.getReportVersion());
        body.put("uptimeSeconds", Math.max(0, (System.currentTimeMillis() - mStartedAt) / 1000));
        body.put("timestamp", System.currentTimeMillis());
        return body;
    }

    private ObjectNode uploaderReport(ConfiguredBroadcast configured)
    {
        ObjectNode node = MAPPER.createObjectNode();
        BroadcastState state = configured.getBroadcastState();

        if(state == null)
        {
            state = BroadcastState.READY;
        }

        AbstractAudioBroadcaster<?> broadcaster = configured.getAudioBroadcaster();
        node.put("name", configured.getBroadcastConfiguration().getName());
        node.put("state", state.name());
        node.put("stateLabel", state.toString());
        node.put("error", isUploaderError(state, broadcaster != null));
        node.put("queueSize", broadcaster == null ? 0 : broadcaster.getAudioQueueSize());
        node.put("streamedCount", broadcaster == null ? 0 : broadcaster.getStreamedAudioCount());
        node.put("errorCount", broadcaster == null ? 0 : broadcaster.getAudioErrorCount());
        node.put("agedOffCount", broadcaster == null ? 0 : broadcaster.getAgedOffAudioCount());
        return node;
    }

    /**
     * Indicates an upload stream problem: an error state, a lost connection, or still READY a minute after startup,
     * which means the stream never connected.
     */
    private boolean isUploaderError(BroadcastState state, boolean hasBroadcaster)
    {
        if(state.isErrorState() || state == BroadcastState.NO_SERVER || state == BroadcastState.NETWORK_UNAVAILABLE)
        {
            return true;
        }

        if(hasBroadcaster && state == BroadcastState.DISCONNECTED)
        {
            return true;
        }

        return state == BroadcastState.READY && System.currentTimeMillis() - mStartedAt > 60_000;
    }

    private ObjectNode tunerReport()
    {
        ObjectNode wrapper = MAPPER.createObjectNode();
        ArrayNode tuners = wrapper.putArray("tuners");
        StringBuilder signature = new StringBuilder();
        List<DiscoveredTuner> discovered = List.of();

        try
        {
            if(mTunerManager != null)
            {
                discovered = mTunerManager.getDiscoveredTunerRegistry().snapshot();
            }
        }
        catch(Exception e)
        {
            mLog.debug("Unable to read tuners for health report", e);
        }

        for(DiscoveredTuner discoveredTuner: discovered)
        {
            TunerStatus status = discoveredTuner.getTunerStatus();
            ObjectNode node = tuners.addObject();
            node.put("id", text(discoveredTuner.getId()));
            node.put("status", status == null ? "" : status.name());
            node.put("statusLabel", status == null ? "" : status.toString());
            node.put("error", text(discoveredTuner.getErrorMessage()));
            signature.append(discoveredTuner.getId()).append(':').append(status).append(';');

            Tuner tuner = null;

            try
            {
                tuner = discoveredTuner.hasTuner() ? discoveredTuner.getTuner() : null;
            }
            catch(Exception e)
            {
                //The tuner can go away while it's read
            }

            if(tuner != null)
            {
                node.put("name", text(tuner.getPreferredName()));
                node.put("locked", tuner.getTunerController().isLockedSampleRate());
                node.put("channelCount", tuner.getChannelSourceManager().getTunerChannelCount());
                node.put("frequencyHz", tuner.getTunerController().getFrequency());
                node.put("frequencyErrorHz", tuner.getTunerController().getMeasuredFrequencyError());
                node.put("frequencyErrorPpm", tuner.getTunerController().getFrequencyCorrection());
            }
            else
            {
                node.put("name", "");
                node.put("locked", false);
                node.put("channelCount", 0);
                node.put("frequencyHz", 0);
                node.put("frequencyErrorHz", 0);
                node.put("frequencyErrorPpm", 0);
            }
        }

        wrapper.put("signature", signature.toString());
        return wrapper;
    }

    private ObjectNode channelReport()
    {
        ObjectNode wrapper = MAPPER.createObjectNode();
        ArrayNode channels = wrapper.putArray("channels");
        StringBuilder signature = new StringBuilder();
        Set<String> seen = new HashSet<>();
        long now = System.currentTimeMillis();

        for(Channel channel: snapshotChannels())
        {
            if(channel == null || channel.isTrafficChannel())
            {
                continue;
            }

            ProcessingChain chain = mChannelProcessingManager == null ? null :
                mChannelProcessingManager.getProcessingChain(channel);
            boolean isProcessing = chain != null;

            if(!isProcessing && !channel.isAutoStart())
            {
                continue;
            }

            DecoderType decoderType = channel.getDecodeConfiguration() == null ? null :
                channel.getDecodeConfiguration().getDecoderType();
            String key = channelKey(channel);
            seen.add(key);

            List<State> states = new ArrayList<>();
            boolean overflow = false;
            AbstractChannelState channelState = chain == null ? null : chain.getChannelState();

            if(channelState != null)
            {
                overflow = channelState.isOverflow();

                for(ChannelMetadata channelMetadata: channelState.getChannelMetadata())
                {
                    ChannelStateIdentifier state = channelMetadata.getChannelStateIdentifier();

                    if(state != null && state.getValue() != null)
                    {
                        states.add(state.getValue());
                    }
                }
            }

            boolean inControl = states.contains(State.CONTROL);
            boolean trunking = isTrunked(decoderType, inControl, key);

            if(trunking && inControl)
            {
                mLastControlSeen.put(key, now);
            }
            else if(trunking)
            {
                mLastControlSeen.putIfAbsent(key, now);
            }

            long sinceControl = 0;
            boolean controlLost = false;

            if(trunking)
            {
                long last = mLastControlSeen.getOrDefault(key, now);
                sinceControl = inControl ? 0 : Math.max(0, (now - last) / 1000);
                controlLost = !inControl && now - last >= CONTROL_LOST_AFTER_MS;
            }

            boolean noTuner = decoderType != null && TRUNKING_DECODERS.contains(decoderType) && !isProcessing &&
                now - mStartedAt > CONTROL_LOST_AFTER_MS;
            ObjectNode node = channels.addObject();
            node.put("name", text(channel.getName()));
            node.put("system", text(channel.getSystem()));
            node.put("site", text(channel.getSite()));
            node.put("decoder", decoderType == null ? "" : decoderType.getDisplayString());
            node.put("trunking", trunking);
            node.put("processing", isProcessing);
            node.put("state", primaryState(states));
            ArrayNode stateNames = node.putArray("states");

            for(State state: states)
            {
                stateNames.add(state.name());
            }

            ArrayNode frequencies = node.putArray("frequencies");

            try
            {
                for(Long frequency: channel.getFrequencyList())
                {
                    if(frequency != null)
                    {
                        frequencies.add(frequency);
                    }
                }
            }
            catch(Exception e)
            {
                //The frequency list can change while it's read
            }

            node.put("secondsSinceControl", sinceControl);
            node.put("controlLost", controlLost);
            node.put("noTuner", noTuner);
            node.put("overflow", overflow);

            if(controlLost || noTuner)
            {
                signature.append(key).append(":lost=").append(controlLost).append(",noTuner=").append(noTuner)
                    .append(';');
            }
        }

        mLastControlSeen.keySet().retainAll(seen);
        wrapper.put("signature", signature.toString());
        return wrapper;
    }

    private static String primaryState(List<State> states)
    {
        if(states.contains(State.CONTROL))
        {
            return State.CONTROL.name();
        }

        return states.isEmpty() ? "" : states.get(0).name();
    }

    /**
     * A channel is trunked once it has locked onto a control channel during this run.  Conventional DMR, P25 and
     * NXDN channels never do, so they never report a lost control channel.
     */
    private boolean isTrunked(DecoderType decoderType, boolean inControl, String key)
    {
        if(decoderType == null || !TRUNKING_DECODERS.contains(decoderType))
        {
            return false;
        }

        if(inControl)
        {
            mKnownTrunked.add(key);
        }

        return mKnownTrunked.contains(key);
    }

    private static String channelKey(Channel channel)
    {
        return text(channel.getSystem()) + "\u0000" + text(channel.getSite()) + "\u0000" + text(channel.getName());
    }

    private static String text(String value)
    {
        return value == null ? "" : value;
    }

    /**
     * Site or upload key without surrounding whitespace, as the Core stream sends it, so a pasted key with a trailing
     * space shares the Core stream's socket and is accepted by the server.
     */
    private static String siteKey(String value)
    {
        return text(value).trim();
    }

    /**
     * Thinline Radio server base URL for a stream host, without the call upload path or a trailing slash.
     * @return base URL or null if the host isn't a valid http or https URL.
     */
    static String serverUrl(String host)
    {
        if(host == null || host.isBlank())
        {
            return null;
        }

        String trimmed = host.trim();

        if(trimmed.endsWith(CALL_UPLOAD_PATH))
        {
            trimmed = trimmed.substring(0, trimmed.length() - CALL_UPLOAD_PATH.length());
        }

        while(trimmed.endsWith("/"))
        {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }

        if(!trimmed.startsWith("https://") && !trimmed.startsWith("http://"))
        {
            return null;
        }

        try
        {
            return URI.create(trimmed).getHost() == null ? null : trimmed;
        }
        catch(IllegalArgumentException e)
        {
            return null;
        }
    }

    /**
     * Websocket URL for a Thinline Radio server base URL.
     */
    static String socketUrl(String server)
    {
        if(server.startsWith("https://"))
        {
            return "wss://" + server.substring("https://".length()) + SOCKET_PATH;
        }

        return "ws://" + server.substring("http://".length()) + SOCKET_PATH;
    }

    private List<ConfiguredBroadcast> snapshotBroadcasts()
    {
        try
        {
            return new ArrayList<>(mBroadcastModel.getConfiguredBroadcasts());
        }
        catch(Exception e)
        {
            mLog.debug("Unable to snapshot stream configurations", e);
            return List.of();
        }
    }

    private List<Channel> snapshotChannels()
    {
        try
        {
            return mChannelModel == null ? List.of() : new ArrayList<>(mChannelModel.getChannels());
        }
        catch(Exception e)
        {
            mLog.debug("Unable to snapshot channels", e);
            return List.of();
        }
    }
}
