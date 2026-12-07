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
import io.github.dsheirer.alias.Alias;
import io.github.dsheirer.alias.AliasAdministrationService;
import io.github.dsheirer.alias.AliasListDefinition;
import io.github.dsheirer.alias.id.AliasID;
import io.github.dsheirer.alias.id.broadcast.BroadcastChannel;
import io.github.dsheirer.alias.id.talkgroup.Talkgroup;
import io.github.dsheirer.alias.id.talkgroup.TalkgroupRange;
import io.github.dsheirer.audio.broadcast.BroadcastConfiguration;
import io.github.dsheirer.audio.broadcast.StreamingAdministrationService;
import io.github.dsheirer.channel.ChannelAdministrationService;
import io.github.dsheirer.channel.ChannelDefinition;
import io.github.dsheirer.channel.ChannelDefinitionCodec;
import io.github.dsheirer.channel.ChannelProtocolRegistry;
import io.github.dsheirer.controller.channel.Channel;
import io.github.dsheirer.module.decode.DecoderType;
import io.github.dsheirer.module.decode.analog.DecodeConfigAnalog;
import io.github.dsheirer.module.decode.config.DecodeConfiguration;
import io.github.dsheirer.module.decode.dmr.DecodeConfigDMR;
import io.github.dsheirer.module.decode.dmr.channel.TimeslotFrequency;
import io.github.dsheirer.module.decode.nbfm.DecodeConfigNBFM;
import io.github.dsheirer.module.decode.nxdn.DecodeConfigNXDN;
import io.github.dsheirer.module.decode.nxdn.channel.ChannelFrequency;
import io.github.dsheirer.module.decode.nxdn.layer3.proprietary.Encoding;
import io.github.dsheirer.module.decode.nxdn.layer3.type.TransmissionMode;
import io.github.dsheirer.module.decode.p25.phase1.DecodeConfigP25;
import io.github.dsheirer.module.decode.p25.phase1.DecodeConfigP25Phase1;
import io.github.dsheirer.module.decode.p25.phase1.Modulation;
import io.github.dsheirer.module.decode.p25.phase2.DecodeConfigP25Phase2;
import io.github.dsheirer.protocol.Protocol;
import io.github.dsheirer.source.config.SourceConfigRemote;
import io.github.dsheirer.source.config.SourceConfigTuner;
import io.github.dsheirer.source.config.SourceConfigTunerMultipleFrequency;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Channels, aliases and alias stream assignments for the Thinline Radio admin page.
 *
 * <p>Message formats follow Thinline's SDRTrunk.  Changes go through VCE's channel, alias and streaming
 * administration services, which validate and save them.  A channel edit loads the saved channel, applies the
 * admin page's fields to a working copy, and saves it with the edit revision it was read at, so an edit made
 * meanwhile in the VCE web pages isn't overwritten.</p>
 */
class ThinlineRadioPlaylist
{
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int ALIAS_PAGE = 200;

    private final ThinlineRadioServices mServices;
    private final Consumer<ObjectNode> mSender;
    private final ThinlineRadioControl.ChannelIds mChannelIds;

    ThinlineRadioPlaylist(ThinlineRadioServices services, Consumer<ObjectNode> sender,
                          ThinlineRadioControl.ChannelIds channelIds)
    {
        mServices = services;
        mSender = sender;
        mChannelIds = channelIds;
    }

    private ChannelAdministrationService channels()
    {
        return mServices.channels();
    }

    private ChannelDefinitionCodec codec()
    {
        return new ChannelDefinitionCodec(channels().protocolRegistry());
    }

    ThinlineRadioControl.Result publish()
    {
        mSender.accept(playlistMessage());
        return ThinlineRadioControl.Result.success();
    }

    ThinlineRadioControl.Result aliases(JsonNode command)
    {
        mSender.accept(aliasMessage(command));
        return ThinlineRadioControl.Result.success();
    }

    /* ---------------------------------------------------------------- channels */

    ThinlineRadioControl.Result saveChannel(JsonNode command, boolean create)
    {
        DecoderType decoder = decoder(text(command, "decoder"));

        if(decoder == null)
        {
            return ThinlineRadioControl.Result.failed("Choose a decoder");
        }

        ChannelProtocolRegistry.Profile profile = channels().protocolRegistry().require(decoder);
        String configurationId = null;
        ChannelDefinition base;
        String editRevision = null;

        if(create)
        {
            base = channels().template(profile.id());
        }
        else
        {
            configurationId = mChannelIds.configurationId(command.path("channelId").asInt(0));

            if(configurationId == null)
            {
                return ThinlineRadioControl.Result.failed("Channel not found");
            }

            ChannelAdministrationService.Entry entry = channels().get(configurationId);
            base = entry.channel();
            editRevision = entry.editRevision();

            if(!base.protocolId().equals(profile.id()))
            {
                return ThinlineRadioControl.Result.failed("To change the decoder, add a new channel");
            }
        }

        long aliasListId = aliasListId(text(command, "aliasList"), base.aliasListId());

        if(aliasListId < 0)
        {
            return ThinlineRadioControl.Result.failed("Alias list not found");
        }

        AliasListDefinition aliasList = mServices.aliasModel().getAliasListDefinition(aliasListId);
        Channel working = codec().toChannel(withoutIdentity(base, aliasListId), aliasList, null);
        applyDecoder(working.getDecodeConfiguration(), command);

        if(!(working.getSourceConfiguration() instanceof SourceConfigRemote) && command.has("frequencies"))
        {
            applySource(working, command);
        }

        ChannelDefinition edited = codec().fromChannel(working);
        String name = text(command, "name").isBlank() ? base.name() : text(command, "name");
        ChannelDefinition saved = new ChannelDefinition(configurationId, edited.protocolId(), text(command, "system"),
            text(command, "site"), name, base.radioResolveId(), aliasListId, edited.source(), edited.settings(),
            edited.frequencyMap(), base.eventLogs(), base.recorders(), base.auxiliaryDecoders(), base.observed(),
            base.useAutoStartOrderForAudio());

        if(create)
        {
            ChannelAdministrationService.MutationResult result = channels().create(saved);
            configurationId = result.configurationIds().isEmpty() ? null : result.configurationIds().getFirst();
        }
        else
        {
            channels().update(configurationId, saved, editRevision, base, true);
        }

        if(configurationId != null && command.has("autoStart"))
        {
            setAutoStart(configurationId, command.path("autoStart").asBoolean(false));
        }

        mSender.accept(playlistMessage());
        return ThinlineRadioControl.Result.success();
    }

    private void setAutoStart(String configurationId, boolean autoStart)
    {
        for(ChannelAdministrationService.ChannelSummary channel: channels().currentCatalog().channels())
        {
            if(configurationId.equals(channel.configurationId()))
            {
                if((channel.autoStartOrder() != null) != autoStart)
                {
                    channels().setAutoStart(List.of(configurationId), autoStart, channels().currentRevision());
                }

                return;
            }
        }
    }

    private static ChannelDefinition withoutIdentity(ChannelDefinition definition, long aliasListId)
    {
        return new ChannelDefinition(null, definition.protocolId(), definition.system(), definition.site(),
            definition.name() == null || definition.name().isBlank() ? "Channel" : definition.name(),
            definition.radioResolveId(), aliasListId, definition.source(), definition.settings(),
            definition.frequencyMap(), definition.eventLogs(), definition.recorders(),
            definition.auxiliaryDecoders(), definition.observed(), definition.useAutoStartOrderForAudio());
    }

    ThinlineRadioControl.Result deleteChannel(JsonNode command)
    {
        String configurationId = mChannelIds.configurationId(command.path("channelId").asInt(0));

        if(configurationId == null)
        {
            return ThinlineRadioControl.Result.failed("Channel not found");
        }

        channels().deleteChannels(List.of(configurationId), channels().currentRevision());
        mSender.accept(playlistMessage());
        return ThinlineRadioControl.Result.success();
    }

    ThinlineRadioControl.Result cloneChannel(JsonNode command)
    {
        String configurationId = mChannelIds.configurationId(command.path("channelId").asInt(0));

        if(configurationId == null)
        {
            return ThinlineRadioControl.Result.failed("Channel not found");
        }

        channels().cloneChannels(List.of(configurationId), channels().currentRevision());
        mSender.accept(playlistMessage());
        return ThinlineRadioControl.Result.success();
    }

    /**
     * Sends the channel's protocol settings, described by VCE's channel protocol definitions.
     */
    ThinlineRadioControl.Result channelSettings(JsonNode command)
    {
        String configurationId = mChannelIds.configurationId(command.path("channelId").asInt(0));

        if(configurationId == null)
        {
            return ThinlineRadioControl.Result.failed("Channel not found");
        }

        mSender.accept(channelSettingsMessage(configurationId, command.path("channelId").asInt(0)));
        return ThinlineRadioControl.Result.success();
    }

    ThinlineRadioControl.Result saveChannelSettings(JsonNode command)
    {
        int number = command.path("channelId").asInt(0);
        String configurationId = mChannelIds.configurationId(number);

        if(configurationId == null)
        {
            return ThinlineRadioControl.Result.failed("Channel not found");
        }

        ChannelAdministrationService.Entry entry = channels().get(configurationId);
        ChannelDefinition base = entry.channel();
        ChannelProtocolRegistry.Profile profile = channels().protocolRegistry().require(base.protocolId());
        Map<String,Object> settings = new LinkedHashMap<>(base.settings());
        JsonNode values = command.path("values");

        for(Iterator<Map.Entry<String,JsonNode>> entries = values.fields(); entries.hasNext(); )
        {
            Map.Entry<String,JsonNode> value = entries.next();
            ChannelProtocolRegistry.FieldRule rule = profile.fields().get("settings." + value.getKey());
            String kind = rule == null ? null : settingKind(rule);

            if(kind == null || "readOnly".equals(kind))
            {
                continue;
            }

            JsonNode node = value.getValue();

            if(node == null || node.isNull())
            {
                settings.remove(value.getKey());
                continue;
            }

            settings.put(value.getKey(), switch(kind)
            {
                case "boolean" -> node.asBoolean();
                case "integer" -> node.asLong() >= Integer.MIN_VALUE && node.asLong() <= Integer.MAX_VALUE ?
                    (Object)node.asInt() : (Object)node.asLong();
                case "number" -> node.asDouble();
                default -> node.asText("");
            });
        }

        ChannelDefinition saved = new ChannelDefinition(configurationId, base.protocolId(), base.system(),
            base.site(), base.name(), base.radioResolveId(), base.aliasListId(), base.source(), settings,
            base.frequencyMap(), base.eventLogs(), base.recorders(), base.auxiliaryDecoders(), base.observed(),
            base.useAutoStartOrderForAudio());
        ThinlineRadioControl.Result result;

        try
        {
            channels().update(configurationId, saved, entry.editRevision(), base, true);
            result = ThinlineRadioControl.Result.success();
        }
        catch(RuntimeException e)
        {
            result = ThinlineRadioControl.Result.failed(e, "Channel change failed");
        }

        mSender.accept(channelSettingsMessage(configurationId, number));

        if(result.ok())
        {
            mSender.accept(playlistMessage());
        }

        return result;
    }

    private ObjectNode channelSettingsMessage(String configurationId, int number)
    {
        ChannelDefinition definition = channels().get(configurationId).channel();
        ChannelProtocolRegistry.Profile profile = channels().protocolRegistry().require(definition.protocolId());
        ArrayNode fields = MAPPER.createArrayNode();

        for(ChannelProtocolRegistry.FieldRule rule: profile.fields().values())
        {
            if(rule.path() == null || !rule.path().startsWith("settings."))
            {
                continue;
            }

            String key = rule.path().substring("settings.".length());

            if(!channels().protocolRegistry().isFieldApplicable(profile, rule.path(), definition.settings()))
            {
                continue;
            }

            String kind = settingKind(rule);

            if(kind == null)
            {
                continue;
            }

            Object value = definition.settings().containsKey(key) ? definition.settings().get(key) :
                rule.defaultValue();
            ObjectNode field = fields.addObject();
            field.put("name", key);
            field.put("label", rule.label() == null ? ThinlineRadioSettings.label(key) : rule.label());
            field.put("readOnly", "readOnly".equals(kind));
            field.put("kind", "readOnly".equals(kind) ? "text" : kind);

            if("enum".equals(kind))
            {
                field.put("value", value == null ? "" : value.toString());
                ArrayNode options = field.putArray("options");

                for(String option: rule.options())
                {
                    ObjectNode node = options.addObject();
                    node.put("value", option);
                    node.put("label", option);
                }
            }
            else
            {
                field.set("value", MAPPER.valueToTree(value));
            }

            if(rule.minimum() != null)
            {
                field.put("minimum", rule.minimum());
            }

            if(rule.maximum() != null)
            {
                field.put("maximum", rule.maximum());
            }
        }

        ObjectNode body = MAPPER.createObjectNode();
        body.put("type", "settings");
        body.put("scope", "channel");
        body.put("id", Integer.toString(number));
        body.put("title", ThinlineRadioControl.text(definition.name()));
        body.set("fields", fields);
        return body;
    }

    /**
     * Admin page field kind for a channel protocol setting, or null for settings the admin page can't edit (lists
     * of frequencies and similar, which the channel editor covers).
     */
    private static String settingKind(ChannelProtocolRegistry.FieldRule rule)
    {
        return switch(rule.type() == null ? "" : rule.type())
        {
            case "boolean" -> "boolean";
            case "integer", "frequency" -> "integer";
            case "number" -> "number";
            case "enum" -> "enum";
            case "text" -> "text";
            case "read_only" -> "readOnly";
            default -> null;
        };
    }

    private void applyDecoder(DecodeConfiguration configuration, JsonNode command)
    {
        if(configuration instanceof DecodeConfigP25Phase1 phase1 && !text(command, "modulation").isBlank())
        {
            phase1.setModulation(Modulation.valueOf(text(command, "modulation")));
        }

        if(configuration instanceof DecodeConfigP25 p25)
        {
            if(command.has("ignoreDataCalls"))
            {
                p25.setIgnoreDataCalls(command.path("ignoreDataCalls").asBoolean(false));
            }

            int pool = command.path("trafficChannelPoolSize").asInt(0);

            if(pool > 0)
            {
                p25.setTrafficChannelPoolSize(pool);
            }
        }

        if(configuration instanceof DecodeConfigP25Phase2 phase2 && command.has("autoDetectScramble"))
        {
            phase2.setAutoDetectScrambleParameters(command.path("autoDetectScramble").asBoolean(true));
        }

        if(configuration instanceof DecodeConfigAnalog analog)
        {
            if(!text(command, "bandwidth").isBlank())
            {
                analog.setBandwidth(DecodeConfigAnalog.Bandwidth.valueOf(text(command, "bandwidth")));
            }

            if(command.has("talkgroup") && command.path("talkgroup").asInt(1) > 0)
            {
                analog.setTalkgroup(command.path("talkgroup").asInt(1));
            }
        }

        if(configuration instanceof DecodeConfigNBFM nbfm && command.has("audioFilter"))
        {
            nbfm.setAudioFilter(command.path("audioFilter").asBoolean(true));
        }

        if(configuration instanceof DecodeConfigDMR dmr)
        {
            if(command.has("ignoreDataCalls"))
            {
                dmr.setIgnoreDataCalls(command.path("ignoreDataCalls").asBoolean(false));
            }

            int pool = command.path("trafficChannelPoolSize").asInt(0);

            if(pool > 0)
            {
                dmr.setTrafficChannelPoolSize(pool);
            }

            if(command.has("timeslots"))
            {
                List<TimeslotFrequency> timeslots = new ArrayList<>();

                for(JsonNode item: command.path("timeslots"))
                {
                    TimeslotFrequency frequency = new TimeslotFrequency();
                    frequency.setNumber(item.path("number").asInt(1));
                    frequency.setDownlinkFrequency(item.path("downlinkHz").asLong(0));
                    frequency.setUplinkFrequency(item.path("uplinkHz").asLong(0));
                    timeslots.add(frequency);
                }

                dmr.setTimeslotMap(timeslots);
            }
        }

        if(configuration instanceof DecodeConfigNXDN nxdn)
        {
            if(!text(command, "transmissionMode").isBlank())
            {
                nxdn.setTransmissionMode(TransmissionMode.valueOf(text(command, "transmissionMode")));
            }

            int pool = command.path("trafficChannelPoolSize").asInt(0);

            if(pool > 0)
            {
                nxdn.setTrafficChannelPoolSize(pool);
            }

            if(command.has("nxdnChannels"))
            {
                List<ChannelFrequency> mapped = new ArrayList<>();

                for(JsonNode item: command.path("nxdnChannels"))
                {
                    mapped.add(new ChannelFrequency(item.path("channel").asInt(1), item.path("downlinkHz").asLong(0),
                        item.path("uplinkHz").asLong(0)));
                }

                nxdn.setChannelMap(mapped);
            }
        }
    }

    private void applySource(Channel channel, JsonNode command)
    {
        List<Long> frequencies = new ArrayList<>();

        for(JsonNode item: command.path("frequencies"))
        {
            long frequency = item.asLong(0);

            if(frequency > 0)
            {
                frequencies.add(frequency);
            }
        }

        String preferred = blankToNull(text(command, "preferredTuner"));

        if(frequencies.size() <= 1)
        {
            SourceConfigTuner source = channel.getSourceConfiguration() instanceof SourceConfigTuner tuner ? tuner :
                new SourceConfigTuner();
            source.setFrequency(frequencies.isEmpty() ? 0 : frequencies.getFirst());
            source.setPreferredTuner(preferred);
            channel.setSourceConfiguration(source);
            return;
        }

        SourceConfigTunerMultipleFrequency source =
            channel.getSourceConfiguration() instanceof SourceConfigTunerMultipleFrequency multiple ? multiple :
                new SourceConfigTunerMultipleFrequency();
        source.setFrequencies(frequencies);
        source.setPreferredTuner(preferred);

        if(command.has("rotationDelay"))
        {
            source.setFrequencyRotationDelay(command.path("rotationDelay").asInt(500));
        }

        channel.setSourceConfiguration(source);
    }

    /* ---------------------------------------------------------------- aliases */

    ThinlineRadioControl.Result saveAlias(JsonNode command)
    {
        String list = text(command, "list");
        String name = text(command, "name");

        if(name.isBlank())
        {
            return ThinlineRadioControl.Result.failed("Alias needs a name");
        }

        AliasListDefinition aliasList = list.isBlank() ? null : mServices.aliasModel().getAliasListDefinition(list);

        if(aliasList == null)
        {
            return ThinlineRadioControl.Result.failed("Choose an alias list that exists in VCE");
        }

        long id = parseLong(command.path("id").asText(""));
        AliasAdministrationService.AliasEntry entry = id > 0 ? mServices.aliases().getAlias(id) : null;

        if(id > 0 && entry == null)
        {
            return ThinlineRadioControl.Result.failed("Alias not found");
        }

        Alias alias = entry != null ? entry.alias() : new Alias(name);
        alias.setName(name);
        alias.setAliasListId(aliasList.getId());
        alias.setAliasListName(aliasList.getName());

        if(command.has("group"))
        {
            alias.setGroup(text(command, "group"));
        }

        if(command.has("record"))
        {
            alias.setRecordable(command.path("record").asBoolean(true));
        }

        if(command.has("talkgroups"))
        {
            ThinlineRadioControl.Result matched = applyTalkgroup(alias, command.path("talkgroups"));

            if(!matched.ok())
            {
                return matched;
            }
        }
        else if(alias.getMatchIdentifier() == null)
        {
            return ThinlineRadioControl.Result.failed("Alias needs a talkgroup");
        }

        if(command.has("streams"))
        {
            Set<BroadcastChannel> streams = new HashSet<>();

            for(JsonNode stream: command.path("streams"))
            {
                BroadcastConfiguration configuration = findStream(stream.asText(""));

                if(configuration != null)
                {
                    streams.add(new BroadcastChannel(configuration.getConfigurationId(), configuration.getName()));
                }
            }

            alias.setBroadcastChannels(streams);
        }

        if(entry == null)
        {
            mServices.aliases().createAlias(alias);
        }
        else
        {
            mServices.aliases().replaceAlias(id, alias, entry.editRevision());
        }

        mSender.accept(playlistMessage());
        mSender.accept(aliasMessage(command));
        return ThinlineRadioControl.Result.success();
    }

    /**
     * A VCE alias matches one talkgroup or one talkgroup range.
     */
    private static ThinlineRadioControl.Result applyTalkgroup(Alias alias, JsonNode talkgroups)
    {
        if(talkgroups.size() > 1)
        {
            return ThinlineRadioControl.Result.failed("A VCE alias matches one talkgroup or one talkgroup range");
        }

        if(talkgroups.isEmpty())
        {
            return alias.getMatchIdentifier() == null ?
                ThinlineRadioControl.Result.failed("Alias needs a talkgroup") : ThinlineRadioControl.Result.success();
        }

        JsonNode item = talkgroups.get(0);
        Protocol protocol = Protocol.valueOf(item.path("protocol").asText("APCO25"));
        AliasID match = "range".equals(item.path("kind").asText("talkgroup")) ?
            new TalkgroupRange(protocol, item.path("min").asInt(0), item.path("max").asInt(0)) :
            new Talkgroup(protocol, item.path("value").asInt(0));
        alias.setMatchIdentifier(match);
        return ThinlineRadioControl.Result.success();
    }

    ThinlineRadioControl.Result deleteAlias(JsonNode command)
    {
        long id = parseLong(command.path("id").asText(""));
        AliasAdministrationService.AliasEntry entry = id > 0 ? mServices.aliases().getAlias(id) : null;

        if(entry == null)
        {
            return ThinlineRadioControl.Result.failed("Alias not found");
        }

        mServices.aliases().deleteAlias(id, entry.editRevision());
        mSender.accept(playlistMessage());
        mSender.accept(aliasMessage(command));
        return ThinlineRadioControl.Result.success();
    }

    ThinlineRadioControl.Result setAliasStream(JsonNode command)
    {
        long id = parseLong(command.path("id").asText(""));

        if(id <= 0)
        {
            return ThinlineRadioControl.Result.failed("Alias not found");
        }

        ThinlineRadioControl.Result result = assign(text(command, "stream"), List.of(id),
            command.path("enabled").asBoolean());

        if(result.ok())
        {
            mSender.accept(aliasMessage(command));
        }

        return result;
    }

    ThinlineRadioControl.Result setAliasStreamAll(JsonNode command)
    {
        List<Long> ids = new ArrayList<>();

        for(Alias alias: matchingAliases(command.path("list").asText(""), command.path("query").asText("")))
        {
            ids.add(alias.getId());
        }

        ThinlineRadioControl.Result result = ThinlineRadioControl.Result.success();

        //The streaming service takes at most 500 changes per save
        for(int start = 0; start < ids.size() && result.ok(); start += 500)
        {
            result = assign(text(command, "stream"), ids.subList(start, Math.min(ids.size(), start + 500)),
                command.path("enabled").asBoolean());
        }

        if(result.ok())
        {
            mSender.accept(aliasMessage(command));
        }

        return result;
    }

    private ThinlineRadioControl.Result assign(String stream, List<Long> aliasIds, boolean enabled)
    {
        BroadcastConfiguration configuration = findStream(stream);

        if(configuration == null)
        {
            return ThinlineRadioControl.Result.failed("Stream not found");
        }

        String id = configuration.getConfigurationId();
        String revision = mServices.streams().aliases(id, "", false, 0, 1).revision();
        mServices.streams().assign(id, enabled ? aliasIds : List.of(), enabled ? List.of() : aliasIds, revision);
        return ThinlineRadioControl.Result.success();
    }

    /* ---------------------------------------------------------------- messages */

    private ObjectNode playlistMessage()
    {
        ObjectNode body = MAPPER.createObjectNode();
        body.put("type", "playlist");
        body.set("channels", channelNodes());
        body.set("aliasLists", aliasListNodes());
        body.putArray("channelMaps");
        ArrayNode tuners = body.putArray("tuners");
        channels().options().tuners().forEach(tuners::add);
        List<DecoderType> decoders = new ArrayList<>();

        for(DecoderType decoder: DecoderType.PRIMARY_DECODERS)
        {
            if(decoder(decoder.name()) != null)
            {
                decoders.add(decoder);
            }
        }

        body.set("decoders", named(decoders, DecoderType::name, DecoderType::getDisplayString));
        body.set("protocols", named(Protocol.TALKGROUP_PROTOCOLS, Protocol::name, Protocol::toString));
        body.set("modulations", named(List.of(Modulation.values()), Modulation::name, Modulation::getLabel));
        ObjectNode bandwidths = body.putObject("bandwidths");
        bandwidths.set("AM", named(DecodeConfigAnalog.Bandwidth.AM_BANDWIDTHS, DecodeConfigAnalog.Bandwidth::name,
            DecodeConfigAnalog.Bandwidth::toString));
        bandwidths.set("NBFM", named(DecodeConfigAnalog.Bandwidth.FM_BANDWIDTHS, DecodeConfigAnalog.Bandwidth::name,
            DecodeConfigAnalog.Bandwidth::toString));
        body.set("nxdnModes", named(List.of(TransmissionMode.values()), TransmissionMode::name,
            TransmissionMode::toString));
        body.putArray("directions");
        body.putArray("mptSync");
        body.set("nxdnEncodings", named(List.of(Encoding.values()), Encoding::name, Encoding::toString));
        return body;
    }

    private ArrayNode channelNodes()
    {
        ArrayNode nodes = MAPPER.createArrayNode();
        Map<String,Channel> live = new LinkedHashMap<>();

        try
        {
            for(Channel channel: new ArrayList<>(mServices.channelModel().getChannels()))
            {
                if(channel != null && channel.getConfigurationId() != null)
                {
                    live.put(channel.getConfigurationId(), channel);
                }
            }
        }
        catch(Exception e)
        {
            //Channels can change while they're read; the summaries below still list them
        }

        for(ChannelAdministrationService.ChannelSummary summary: channels().currentCatalog().channels())
        {
            if(summary.configurationId() == null)
            {
                continue;
            }

            Channel channel = live.get(summary.configurationId());
            ObjectNode node = nodes.addObject();
            node.put("id", mChannelIds.number(summary.configurationId()));
            node.put("system", ThinlineRadioControl.text(summary.system()));
            node.put("site", ThinlineRadioControl.text(summary.site()));
            node.put("name", ThinlineRadioControl.text(summary.name()));
            node.put("aliasList", ThinlineRadioControl.text(summary.aliasListName()));
            node.put("autoStart", summary.autoStartOrder() != null);
            node.put("order", summary.autoStartOrder() == null ? 0 : summary.autoStartOrder());
            node.put("processing",
                summary.processingState() == ChannelAdministrationService.ProcessingState.RUNNING);
            DecodeConfiguration configuration = channel == null ? null : channel.getDecodeConfiguration();
            node.put("decoder", configuration == null ? "" : configuration.getDecoderType().name());
            node.put("decoderLabel", configuration == null ? ThinlineRadioControl.text(summary.protocolLabel()) :
                configuration.getDecoderType().getDisplayString());
            writeDecoder(node, configuration);
            writeSource(node, channel, summary);
        }

        return nodes;
    }

    private static void writeDecoder(ObjectNode node, DecodeConfiguration configuration)
    {
        node.put("modulation", "");
        node.put("ignoreDataCalls", false);
        node.put("trafficChannelPoolSize", DecodeConfiguration.TRAFFIC_CHANNEL_LIMIT_DEFAULT);
        node.put("autoDetectScramble", true);
        node.put("bandwidth", "");
        node.put("talkgroup", 1);
        node.put("squelchThreshold", 0);
        node.put("squelchAutoTrack", false);
        node.put("audioFilter", true);
        node.put("channelMap", "");
        node.put("messageDirection", "");
        node.put("sync", "");
        node.put("callTimeout", 10);
        node.put("transmissionMode", "");
        node.putArray("timeslots");
        node.putArray("nxdnChannels");

        if(configuration instanceof DecodeConfigP25Phase1 phase1 && phase1.getModulation() != null)
        {
            node.put("modulation", phase1.getModulation().name());
        }

        if(configuration instanceof DecodeConfigP25 p25)
        {
            node.put("ignoreDataCalls", p25.getIgnoreDataCalls());
            node.put("trafficChannelPoolSize", p25.getTrafficChannelPoolSize());
        }

        if(configuration instanceof DecodeConfigP25Phase2 phase2)
        {
            node.put("autoDetectScramble", phase2.isAutoDetectScrambleParameters());
        }

        if(configuration instanceof DecodeConfigAnalog analog)
        {
            if(analog.getBandwidth() != null)
            {
                node.put("bandwidth", analog.getBandwidth().name());
            }

            node.put("talkgroup", analog.getTalkgroup());
        }

        if(configuration instanceof DecodeConfigNBFM nbfm)
        {
            node.put("audioFilter", nbfm.isAudioFilter());
        }

        if(configuration instanceof DecodeConfigDMR dmr)
        {
            node.put("ignoreDataCalls", dmr.getIgnoreDataCalls());
            node.put("trafficChannelPoolSize", dmr.getTrafficChannelPoolSize());
            ArrayNode timeslots = node.putArray("timeslots");

            if(dmr.getTimeslotMap() != null)
            {
                for(TimeslotFrequency frequency: dmr.getTimeslotMap())
                {
                    ObjectNode item = timeslots.addObject();
                    item.put("number", frequency.getNumber());
                    item.put("downlinkHz", frequency.getDownlinkFrequency());
                    item.put("uplinkHz", frequency.getUplinkFrequency());
                }
            }
        }

        if(configuration instanceof DecodeConfigNXDN nxdn)
        {
            if(nxdn.getTransmissionMode() != null)
            {
                node.put("transmissionMode", nxdn.getTransmissionMode().name());
            }

            node.put("trafficChannelPoolSize", nxdn.getTrafficChannelPoolSize());
            ArrayNode mapped = node.putArray("nxdnChannels");

            if(nxdn.getChannelMap() != null)
            {
                for(ChannelFrequency frequency: nxdn.getChannelMap())
                {
                    ObjectNode item = mapped.addObject();
                    item.put("channel", frequency.getChannel());
                    item.put("downlinkHz", frequency.getDownlink());
                    item.put("uplinkHz", frequency.getUplink());
                }
            }
        }
    }

    private static void writeSource(ObjectNode node, Channel channel,
                                    ChannelAdministrationService.ChannelSummary summary)
    {
        ArrayNode frequencies = node.putArray("frequencies");
        node.put("preferredTuner", "");
        node.put("rotationDelay", 500);

        if(channel != null && channel.getSourceConfiguration() instanceof SourceConfigTunerMultipleFrequency multiple)
        {
            if(multiple.getFrequencies() != null)
            {
                for(Long frequency: multiple.getFrequencies())
                {
                    if(frequency != null && frequency > 0)
                    {
                        frequencies.add(frequency);
                    }
                }
            }

            node.put("preferredTuner", ThinlineRadioControl.text(multiple.getPreferredTuner()));
            node.put("rotationDelay", multiple.getFrequencyRotationDelay());
        }
        else if(channel != null && channel.getSourceConfiguration() instanceof SourceConfigTuner tuner)
        {
            if(tuner.getFrequency() > 0)
            {
                frequencies.add(tuner.getFrequency());
            }

            node.put("preferredTuner", ThinlineRadioControl.text(tuner.getPreferredTuner()));
        }
        else
        {
            summary.frequenciesHz().forEach(frequencies::add);
        }
    }

    private ArrayNode aliasListNodes()
    {
        ArrayNode lists = MAPPER.createArrayNode();
        AliasAdministrationService.Catalog catalog = mServices.aliases().catalog(true);

        for(AliasListDefinition list: catalog.aliasLists())
        {
            if(list.getName() == null || list.getName().isBlank())
            {
                continue;
            }

            ObjectNode node = lists.addObject();
            node.put("name", list.getName());
            node.put("count", catalog.aliasCounts() == null ? 0 :
                catalog.aliasCounts().getOrDefault(list.getId(), 0));
        }

        return lists;
    }

    private ObjectNode aliasMessage(JsonNode command)
    {
        String list = command.path("list").asText("");
        String query = command.path("query").asText("");
        int offset = command.path("offset").asInt(0);
        List<Alias> matched = matchingAliases(list, query);
        int start = Math.max(0, offset);

        if(start > matched.size())
        {
            start = 0;
        }

        ObjectNode body = MAPPER.createObjectNode();
        body.put("type", "aliases");
        body.put("purpose", command.path("purpose").asText(""));
        body.put("list", list);
        body.put("query", query == null ? "" : query);
        body.put("offset", start);
        body.put("total", matched.size());
        ArrayNode aliases = body.putArray("aliases");

        for(int index = start; index < matched.size() && aliases.size() < ALIAS_PAGE; index++)
        {
            aliases.add(aliasNode(matched.get(index)));
        }

        return body;
    }

    private List<Alias> matchingAliases(String list, String query)
    {
        String needle = query == null ? "" : query.trim().toLowerCase(Locale.ROOT);
        List<Alias> matched = new ArrayList<>();

        for(Alias alias: new ArrayList<>(mServices.aliasModel().getAliases()))
        {
            if(alias == null || (!list.isBlank() && !list.equals(ThinlineRadioControl.text(alias.getAliasListName()))))
            {
                continue;
            }

            if(!needle.isEmpty() && !aliasText(alias).contains(needle))
            {
                continue;
            }

            matched.add(alias);
        }

        return matched;
    }

    private static ObjectNode aliasNode(Alias alias)
    {
        ObjectNode node = MAPPER.createObjectNode();
        node.put("id", Long.toString(alias.getId()));
        node.put("name", ThinlineRadioControl.text(alias.getName()));
        node.put("group", ThinlineRadioControl.text(alias.getGroup()));
        node.put("list", ThinlineRadioControl.text(alias.getAliasListName()));
        node.put("record", alias.isRecordable());
        node.put("priority", 100);
        ArrayNode talkgroups = node.putArray("talkgroups");
        ArrayNode streams = node.putArray("streams");
        int extras = 0;
        AliasID match = alias.getMatchIdentifier();

        if(match instanceof Talkgroup talkgroup)
        {
            ObjectNode item = talkgroups.addObject();
            item.put("kind", "talkgroup");
            item.put("protocol", talkgroup.getProtocol() == null ? Protocol.APCO25.name() :
                talkgroup.getProtocol().name());
            item.put("value", talkgroup.getValue());
            item.put("min", talkgroup.getValue());
            item.put("max", talkgroup.getValue());
        }
        else if(match instanceof TalkgroupRange range)
        {
            ObjectNode item = talkgroups.addObject();
            item.put("kind", "range");
            item.put("protocol", range.getProtocol() == null ? Protocol.APCO25.name() : range.getProtocol().name());
            item.put("value", range.getMinTalkgroup());
            item.put("min", range.getMinTalkgroup());
            item.put("max", range.getMaxTalkgroup());
        }
        else if(match != null)
        {
            extras++;
        }

        for(BroadcastChannel channel: alias.getBroadcastChannels())
        {
            streams.add(ThinlineRadioControl.text(channel.getChannelName()));
        }

        node.put("extras", extras);
        return node;
    }

    private static String aliasText(Alias alias)
    {
        StringBuilder text = new StringBuilder();
        text.append(ThinlineRadioControl.text(alias.getName()).toLowerCase(Locale.ROOT)).append(' ');
        text.append(ThinlineRadioControl.text(alias.getGroup()).toLowerCase(Locale.ROOT)).append(' ');

        if(alias.getMatchIdentifier() instanceof Talkgroup talkgroup)
        {
            text.append(talkgroup.getValue()).append(' ');
        }
        else if(alias.getMatchIdentifier() instanceof TalkgroupRange range)
        {
            text.append(range.getMinTalkgroup()).append(' ').append(range.getMaxTalkgroup()).append(' ');
        }

        return text.toString();
    }

    private static <T> ArrayNode named(Iterable<T> values, Function<T,String> name, Function<T,String> label)
    {
        ArrayNode array = MAPPER.createArrayNode();

        for(T value: values)
        {
            ObjectNode node = array.addObject();
            node.put("name", name.apply(value));
            node.put("label", label.apply(value));
        }

        return array;
    }

    /* ---------------------------------------------------------------- lookups */

    /**
     * Alias list ID for a name, the current one when the name is blank, or -1 if no list has that name.
     */
    private long aliasListId(String name, long current)
    {
        if(name == null || name.isBlank())
        {
            return current;
        }

        AliasListDefinition list = mServices.aliasModel().getAliasListDefinition(name);
        return list == null ? -1 : list.getId();
    }

    private BroadcastConfiguration findStream(String name)
    {
        for(BroadcastConfiguration configuration: mServices.broadcastModel().getBroadcastConfigurations())
        {
            if(configuration != null && Objects.equals(configuration.getName(), name))
            {
                return configuration;
            }
        }

        return null;
    }

    /**
     * Decoder the admin page may choose: one VCE has a channel protocol for.
     */
    private DecoderType decoder(String name)
    {
        if(name == null || name.isBlank())
        {
            return null;
        }

        try
        {
            DecoderType decoder = DecoderType.valueOf(name);

            if(!DecoderType.PRIMARY_DECODERS.contains(decoder))
            {
                return null;
            }

            channels().protocolRegistry().require(decoder);
            return decoder;
        }
        catch(IllegalArgumentException e)
        {
            return null;
        }
    }

    private static long parseLong(String value)
    {
        try
        {
            return Long.parseLong(value.trim());
        }
        catch(Exception e)
        {
            return 0;
        }
    }

    private static String text(JsonNode command, String field)
    {
        JsonNode node = command.get(field);
        return node == null || node.isNull() ? "" : node.asText("");
    }

    private static String blankToNull(String value)
    {
        return value == null || value.isBlank() ? null : value;
    }
}
