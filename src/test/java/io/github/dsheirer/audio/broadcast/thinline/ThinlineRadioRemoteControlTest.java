/*
 * *****************************************************************************
 * Copyright (C) 2026 Dennis Sheirer
 * *****************************************************************************
 */
package io.github.dsheirer.audio.broadcast.thinline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.dsheirer.alias.AliasModel;
import io.github.dsheirer.alias.id.broadcast.BroadcastChannel;
import io.github.dsheirer.audio.broadcast.AudioRecording;
import io.github.dsheirer.audio.broadcast.BroadcastDeliveryEvidence;
import io.github.dsheirer.audio.broadcast.BroadcastEvent;
package io.github.dsheirer.audio.broadcast.thinline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.dsheirer.preference.UserPreferences;
import io.github.dsheirer.preference.thinline.ThinlineRadioPreference;
import org.junit.jupiter.api.Test;

class ThinlineRadioRemoteControlTest
{
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static JsonNode command(String name, boolean enabled)
    {
        return MAPPER.createObjectNode().put("command", name).put("enabled", enabled);
    }

    @Test
    void everyChangeNeedsItsPermissionAndReadsAndTurningThingsOffDoNot()
    {
        assertEquals(ThinlineRadioPreference.Remote.DESKTOP,
            ThinlineRadioHealthReporter.requiredRemote("desktop", command("desktop", true)));
        assertNull(ThinlineRadioHealthReporter.requiredRemote("desktop", command("desktop", false)));
        assertEquals(ThinlineRadioPreference.Remote.DESKTOP,
            ThinlineRadioHealthReporter.requiredRemote("desktopInput", command("desktopInput", false)));
        assertEquals(ThinlineRadioPreference.Remote.SPECTRUM,
            ThinlineRadioHealthReporter.requiredRemote("spectrum", command("spectrum", true)));
        assertNull(ThinlineRadioHealthReporter.requiredRemote("spectrum", command("spectrum", false)));

        for(String name: new String[]{"setTuner", "setPpm", "setFrequency", "saveTunerSettings"})
        {
            assertEquals(ThinlineRadioPreference.Remote.TUNERS,
                ThinlineRadioHealthReporter.requiredRemote(name, command(name, true)), name);
        }

        for(String name: new String[]{"setChannel", "saveChannel", "addChannel", "deleteChannel", "cloneChannel",
            "saveChannelSettings"})
        {
            assertEquals(ThinlineRadioPreference.Remote.CHANNELS,
                ThinlineRadioHealthReporter.requiredRemote(name, command(name, true)), name);
        }

        for(String name: new String[]{"saveAlias", "deleteAlias"})
        {
            assertEquals(ThinlineRadioPreference.Remote.ALIASES,
                ThinlineRadioHealthReporter.requiredRemote(name, command(name, true)), name);
        }

        for(String name: new String[]{"setStream", "saveStreamSettings", "addStream", "deleteStream",
            "setAliasStream", "setAliasStreamAll"})
        {
            assertEquals(ThinlineRadioPreference.Remote.STREAMS,
                ThinlineRadioHealthReporter.requiredRemote(name, command(name, true)), name);
        }

        assertEquals(ThinlineRadioPreference.Remote.PREFERENCES,
            ThinlineRadioHealthReporter.requiredRemote("savePreferences", command("savePreferences", true)));

        for(String name: new String[]{"watch", "playlist", "aliases", "channelSettings", "tunerSettings",
            "streamSettings", "preferences", "report"})
        {
            assertNull(ThinlineRadioHealthReporter.requiredRemote(name, command(name, true)), name);
        }
    }

    @Test
    void remoteControlIsOffUntilAllowed()
    {
        ThinlineRadioPreference preference = new UserPreferences().getThinlineRadioPreference();
        ThinlineRadioPreference.Remote remote = ThinlineRadioPreference.Remote.CHANNELS;
        boolean before = preference.isRemoteAllowed(remote);

        try
        {
            preference.setRemoteAllowed(remote, false);
            assertFalse(preference.isRemoteAllowed(remote));
            preference.setRemoteAllowed(remote, true);
            assertTrue(preference.isRemoteAllowed(remote));
            assertEquals("channels", remote.key());
        }
        finally
        {
            preference.setRemoteAllowed(remote, before);
        }
    }

    @Test
    void channelNumbersStayTheSameForAChannel()
    {
        ThinlineRadioControl.ChannelIds ids = new ThinlineRadioControl.ChannelIds();
        int first = ids.number("channel-a");
        int second = ids.number("channel-b");
        assertEquals(first, ids.number("channel-a"));
        assertNotEquals(first, second);
        assertEquals("channel-b", ids.configurationId(second));
        assertNull(ids.configurationId(999));
    }
}
