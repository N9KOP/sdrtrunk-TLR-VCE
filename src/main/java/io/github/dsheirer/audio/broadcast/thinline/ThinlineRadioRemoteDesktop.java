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
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;

/**
 * Thinline Radio remote desktop. The desktop app supplies the real one; a headless receiver has none.
 */
public interface ThinlineRadioRemoteDesktop
{
    /**
     * Whether there is a window to show.
     */
    boolean isAvailable();

    /**
     * Starts or stops sending the window.
     */
    void setEnabled(boolean enabled);

    /**
     * Applies a pointer or key event from the server.
     */
    void input(JsonNode command);

    /**
     * Makes a remote desktop for one server connection.
     */
    @FunctionalInterface
    interface Factory
    {
        ThinlineRadioRemoteDesktop create(Predicate<ObjectNode> send, BooleanSupplier ready);
    }

    /**
     * Remote desktop when VCE has no window.
     */
    ThinlineRadioRemoteDesktop NONE = new ThinlineRadioRemoteDesktop()
    {
        @Override
        public boolean isAvailable()
        {
            return false;
        }

        @Override
        public void setEnabled(boolean enabled)
        {
        }

        @Override
        public void input(JsonNode command)
        {
        }
    };
}
