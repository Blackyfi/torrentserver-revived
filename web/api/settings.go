package api

import (
	"encoding/json"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/pkg/errors"

	sets "server/settings"
	"server/torr"
)

// Action: get, set, def
type setsReqJS struct {
	requestI
	Sets json.RawMessage `json:"sets,omitempty"`
}

// settings godoc
//
//	@Summary		Get / Set server settings
//	@Description	Allow to get or set server settings.
//
//	@Tags			API
//
//	@Param			request	body	setsReqJS	true	"Settings request"
//
//	@Accept			json
//	@Produce		json
//	@Success		200	{object}	sets.BTSets	"Depends on what action has been asked"
//	@Router			/settings [post]
func settings(c *gin.Context) {
	var req setsReqJS
	err := c.ShouldBindJSON(&req)
	if err != nil {
		c.AbortWithError(http.StatusBadRequest, err)
		return
	}

	if req.Action == "get" {
		c.JSON(200, sets.Current())
		return
	} else if req.Action == "set" {
		// A client only sends the fields it cares about. Decoding on top of the
		// current values keeps the rest, where a blank struct would reset them to
		// zero (no default trackers, a 5% reader window...).
		merged := *sets.Current()
		if err := json.Unmarshal(req.Sets, &merged); err != nil {
			c.AbortWithError(http.StatusBadRequest, err)
			return
		}
		torr.SetSettings(&merged)
		c.Status(200)
		return
	} else if req.Action == "def" {
		torr.SetDefSettings()
		c.Status(200)
		return
	}
	c.AbortWithError(http.StatusBadRequest, errors.New("action is empty"))
}
