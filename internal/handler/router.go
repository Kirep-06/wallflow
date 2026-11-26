package handler

import (
	"github.com/gin-gonic/gin"

	"wallpaper-feed/internal/middleware"
	"wallpaper-feed/internal/pkg/errno"
	"wallpaper-feed/internal/pkg/response"
	"wallpaper-feed/internal/service"
)

// RouterDeps 聚合路由注册所需的最小依赖。
type RouterDeps struct {
	IsDev              bool
	AuthService        *service.AuthService
	AuthHandler        *AuthHandler
	UserHandler        *UserHandler
	FollowHandler      *FollowHandler
	FeedHandler        *FeedHandler
	MetaHandler        *MetaHandler
	UploadHandler      *UploadHandler
	WallpaperHandler   *WallpaperHandler
	InteractionHandler *InteractionHandler
	AdminMetaService   *service.AdminMetaService
	AdminMetaHandler   *AdminMetaHandler
}

// NewRouter 装配全局中间件与全部 HTTP 路由（M1 ~ M7）。
func NewRouter(deps RouterDeps) *gin.Engine {
	if deps.IsDev {
		gin.SetMode(gin.DebugMode)
	} else {
		gin.SetMode(gin.ReleaseMode)
	}

	r := gin.New()
	// 仅信任本机与内网反向代理（Caddy / Nginx / Docker 网桥），防止公网客户端伪造 X-Forwarded-For。
	_ = r.SetTrustedProxies([]string{
		"127.0.0.1/32",
		"::1/128",
		"10.0.0.0/8",
		"172.16.0.0/12",
		"192.168.0.0/16",
	})
	r.Use(middleware.Recovery(), middleware.RequestLog())
	if deps.IsDev {
		r.Use(middleware.CORS(true, nil))
	}

	r.NoRoute(func(c *gin.Context) {
		response.Fail(c, errno.ErrNotFound)
	})

	// 存活探测
	r.GET("/healthz", func(c *gin.Context) {
		response.OK(c, gin.H{"status": "ok"})
	})

	authRequired := middleware.AuthRequired(deps.AuthService)
	authOptional := middleware.AuthOptional(deps.AuthService)

	// 高危与高成本接口按 IP 限流（防注册/撞库打满 bcrypt CPU、防刷上传凭证与下载计数）
	registerLimit := middleware.RateLimitByIP(5.0/60.0, 5)
	loginLimit := middleware.RateLimitByIP(15.0/60.0, 10)
	uploadTokenLimit := middleware.RateLimitByIP(20.0/60.0, 10)
	createWallpaperLimit := middleware.RateLimitByIP(10.0/60.0, 5)
	downloadLimit := middleware.RateLimitByIP(30.0/60.0, 15)
	commentLimit := middleware.RateLimitByIP(20.0/60.0, 10)

	v1 := r.Group("/api/v1")
	{
		// M1: 认证与用户
		auth := v1.Group("/auth")
		{
			auth.POST("/register", registerLimit, deps.AuthHandler.Register)
			auth.POST("/login", loginLimit, deps.AuthHandler.Login)
			auth.POST("/refresh", loginLimit, deps.AuthHandler.Refresh)
			auth.POST("/logout", authRequired, deps.AuthHandler.Logout)
		}

		users := v1.Group("/users")
		{
			users.GET("/me", authRequired, deps.UserHandler.GetMe)
			users.PATCH("/me", authRequired, deps.UserHandler.PatchMe)
			users.GET("/me/favorites", authRequired, deps.InteractionHandler.ListMyFavorites)
			users.GET("/me/likes", authRequired, deps.InteractionHandler.ListMyLikes)
			users.GET("/:id", authOptional, deps.UserHandler.GetPublicProfile)
			users.GET("/:id/wallpapers", authOptional, deps.WallpaperHandler.ListUserWallpapers)
			users.POST("/:id/follow", authRequired, deps.FollowHandler.Follow)
			users.DELETE("/:id/follow", authRequired, deps.FollowHandler.Unfollow)
			users.GET("/:id/following", authOptional, deps.FollowHandler.ListFollowing)
			users.GET("/:id/followers", authOptional, deps.FollowHandler.ListFollowers)
		}

		// M2 + M3 + M6: 标签、直传凭证（含本地直传/读取端点）、作品流与互动
		v1.GET("/tags", deps.MetaHandler.ListTags)
		v1.POST("/uploads/token", authRequired, uploadTokenLimit, deps.UploadHandler.CreateUploadToken)
		v1.POST("/uploads/local", deps.UploadHandler.UploadLocalFile)
		v1.GET("/uploads/files/*filepath", deps.UploadHandler.ServeLocalFile)

		wallpapers := v1.Group("/wallpapers")
		{
			wallpapers.GET("", authOptional, deps.WallpaperHandler.ListWallpapers)
			wallpapers.GET("/:id", authOptional, deps.WallpaperHandler.GetWallpaperDetail)
			wallpapers.POST("", authRequired, createWallpaperLimit, deps.WallpaperHandler.CreateWallpaper)
			wallpapers.DELETE("/:id", authRequired, deps.WallpaperHandler.DeleteWallpaper)
			wallpapers.POST("/:id/like", authRequired, deps.InteractionHandler.Like)
			wallpapers.DELETE("/:id/like", authRequired, deps.InteractionHandler.Unlike)
			wallpapers.POST("/:id/favorite", authRequired, deps.InteractionHandler.Favorite)
			wallpapers.DELETE("/:id/favorite", authRequired, deps.InteractionHandler.Unfavorite)
			wallpapers.POST("/:id/download", authOptional, downloadLimit, deps.InteractionHandler.RecordDownload)
			wallpapers.GET("/:id/comments", authOptional, deps.InteractionHandler.ListComments)
			wallpapers.POST("/:id/comments", authRequired, commentLimit, deps.InteractionHandler.CreateComment)
		}

		// M6: 一级评论管理
		v1.DELETE("/comments/:id", authRequired, deps.InteractionHandler.DeleteComment)

		// M5 / M7: 推拉结合关注流与全站热门榜
		v1.GET("/feed/following", authRequired, deps.FeedHandler.ListFollowingFeed)
		v1.GET("/feed/hot", authOptional, deps.FeedHandler.ListHotFeed)

		// 管理后台：标签管理（白名单管理员鉴权）
		if deps.AdminMetaHandler != nil {
			admin := v1.Group("/admin", authRequired, middleware.AdminRequired(deps.AdminMetaService))
			{
				admin.GET("/me", deps.AdminMetaHandler.GetMe)
				admin.GET("/tags", deps.AdminMetaHandler.ListTags)
				admin.POST("/tags", deps.AdminMetaHandler.CreateTag)
				admin.PATCH("/tags/:id", deps.AdminMetaHandler.UpdateTag)
				admin.DELETE("/tags/:id", deps.AdminMetaHandler.DeleteTag)
			}
		}
	}

	return r
}
