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

import io.github.dsheirer.alias.AliasAdministrationService;
import io.github.dsheirer.alias.AliasModel;
import io.github.dsheirer.audio.broadcast.BroadcastModel;
import io.github.dsheirer.audio.broadcast.StreamingAdministrationService;
import io.github.dsheirer.channel.ChannelAdministrationService;
import io.github.dsheirer.controller.channel.ChannelModel;
import io.github.dsheirer.controller.channel.ChannelProcessingManager;
import io.github.dsheirer.preference.UserPreferences;
import io.github.dsheirer.source.tuner.manager.TunerManager;
import io.github.dsheirer.source.tuner.manager.TunerSettingsService;
import io.github.dsheirer.stats.TunerDiagnosticService;
import java.util.function.Supplier;
import javax.swing.JFrame;

/**
 * The receiver services that Thinline Radio remote control reads and changes through, so every remote change is
 * checked, saved and applied the same way as a change made in the VCE web pages.
 *
 * @param preferences receiver preferences
 * @param broadcastModel stream configurations and states
 * @param channelModel configured channels
 * @param channelProcessingManager running channels
 * @param aliasModel aliases
 * @param tunerManager discovered tuners
 * @param tunerSettings tuner settings, state and saving
 * @param tunerSpectrum tuner spectrum sessions
 * @param channels channel administration
 * @param aliases alias administration
 * @param streams stream administration
 * @param window VCE's desktop window, or null while it has none
 */
public record ThinlineRadioServices(UserPreferences preferences, BroadcastModel broadcastModel,
                                    ChannelModel channelModel, ChannelProcessingManager channelProcessingManager,
                                    AliasModel aliasModel, TunerManager tunerManager,
                                    TunerSettingsService tunerSettings, TunerDiagnosticService tunerSpectrum,
                                    ChannelAdministrationService channels, AliasAdministrationService aliases,
                                    StreamingAdministrationService streams, Supplier<JFrame> window)
{
}
